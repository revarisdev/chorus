use crate::protocol::PacketReceived;
use crate::world::chunks::net::ChunkDelivery;
use bedrock::protocol::v662::packets::NetworkStackLatencyPacket;
use bevy_ecs::message::MessageReader;
use bevy_ecs::prelude::Query;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

const FIRST_WINDOW: usize = 32;
const MIN_WINDOW: usize = 4;
const MAX_WINDOW: usize = 4096;
const MARKERS_PER_WINDOW: usize = 4;
const MAX_MARKERS: usize = 32;
const LAST_MARKER_ID: u64 = 999;

/// How long chunks may queue on top of the shortest round trip.
const TARGET_QUEUE: Duration = Duration::from_millis(450);
/// How long chunks wait for a client that has not answered anything yet.
const FIRST_PATIENCE: Duration = Duration::from_secs(2);
const PATIENCE: Duration = Duration::from_secs(5);

/// Limits the chunks on their way to a client, as chunks queue on the same ordered channel as all other packets.
///
/// Latency packets between the chunks mark how far the client has got. The window is what the client receives within its shortest round trip plus [`TARGET_QUEUE`].
/// A client that leaves a marker unanswered for too long gets its chunks without a limit until it answers again.
pub struct Pacing {
    window: usize,
    sent: usize,
    received: usize,
    round_trip: Option<Duration>,
    answers: bool,
    last_id: u64,
    markers: VecDeque<Marker>,
}

struct Marker {
    id: u64,
    at: Instant,
    sent: usize,
    received: usize,
}

impl Default for Pacing {
    fn default() -> Self {
        Self {
            window: FIRST_WINDOW,
            sent: 0,
            received: 0,
            round_trip: None,
            answers: false,
            last_id: 0,
            markers: VecDeque::new(),
        }
    }
}

impl Pacing {
    fn patience(&self) -> Duration {
        if self.answers { PATIENCE } else { FIRST_PATIENCE }
    }

    fn is_ignored(&self, now: Instant) -> bool {
        self.markers.front().is_some_and(|oldest| now.duration_since(oldest.at) > self.patience())
    }

    /// The number of chunks that may be sent now.
    pub fn allowance(&self, now: Instant) -> usize {
        if self.is_ignored(now) {
            return usize::MAX;
        }
        // only a marker can tell that chunks have arrived, so without one nothing may be held back
        let on_the_way = if self.markers.is_empty() { 0 } else { self.sent - self.received };
        self.window.saturating_sub(on_the_way).min(self.step())
    }

    /// The number of chunks after which a marker follows, so the answers come in small steps.
    fn step(&self) -> usize {
        self.window.div_ceil(MARKERS_PER_WINDOW)
    }

    /// Takes a round trip measured by the transport, which does not include the chunks that wait on the server.
    pub fn observe_round_trip(&mut self, round_trip: Duration) {
        self.round_trip = Some(self.round_trip.map_or(round_trip, |shortest| shortest.min(round_trip)));
    }

    /// Counts chunks that were sent and returns the marker that has to follow them, if one is due.
    pub fn record(&mut self, chunks: usize, now: Instant) -> Option<NetworkStackLatencyPacket> {
        self.sent += chunks;
        let due = match self.markers.back() {
            None => true,
            Some(last) if self.is_ignored(now) => now.duration_since(last.at) > self.patience(),
            Some(last) => self.sent - last.sent >= self.step(),
        };
        if chunks == 0 || !due {
            return None;
        }
        if self.markers.len() == MAX_MARKERS {
            self.markers.pop_front();
        }
        self.last_id = self.last_id % LAST_MARKER_ID + 1;
        self.markers.push_back(Marker {
            id: self.last_id,
            at: now,
            sent: self.sent,
            received: self.received,
        });
        Some(NetworkStackLatencyPacket {
            creation_time: self.last_id * 1_000_000,
            is_from_server: true,
        })
    }

    /// Takes the answer to a marker, which also covers the markers sent before it. Anything else is ignored.
    pub fn answer(&mut self, creation_time: u64, now: Instant) {
        let id = marker_id(creation_time);
        let Some(index) = self.markers.iter().position(|marker| marker.id == id) else { return };
        let Some(marker) = self.markers.drain(..=index).next_back() else { return };
        self.answers = true;
        self.received = marker.sent;

        let taken = now.duration_since(marker.at).max(Duration::from_millis(1));
        self.observe_round_trip(taken);
        let wanted = self.round_trip.unwrap_or(taken) + TARGET_QUEUE;
        let fitting = ((marker.sent - marker.received) as f64 * wanted.div_duration_f64(taken)) as usize;
        self.window = if taken > wanted { fitting } else { fitting.max(self.window) }.clamp(MIN_WINDOW, MAX_WINDOW);
    }
}

/// Clients return the time in another unit on some platforms, always a power of 1000 apart.
fn marker_id(mut creation_time: u64) -> u64 {
    while creation_time != 0 && creation_time.is_multiple_of(1000) {
        creation_time /= 1000;
    }
    creation_time
}

pub fn handle_marker_answers(mut reader: MessageReader<PacketReceived<NetworkStackLatencyPacket>>, mut deliveries: Query<&mut ChunkDelivery>) {
    let now = Instant::now();
    for message in reader.read() {
        if let Ok(mut delivery) = deliveries.get_mut(message.entity) {
            delivery.pacing.answer(message.packet.creation_time, now);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TICK: Duration = Duration::from_millis(50);
    const CHUNKS: usize = 900;

    /// A client behind a link that carries `rate` chunks a second.
    struct Client {
        rate: f64,
        delay: Duration,
        answer: fn(u64) -> Option<u64>,
    }

    struct Outcome {
        all_received: Duration,
        longest_queue: Duration,
        markers: usize,
    }

    impl Client {
        fn load(&self, paced: bool) -> Outcome {
            let start = Instant::now();
            let mut pacing = Pacing::default();
            pacing.observe_round_trip(self.delay);
            let (mut sent, mut markers, mut free) = (0, 0, start);
            let mut longest_queue = Duration::ZERO;
            let mut answers: VecDeque<(Instant, u64)> = VecDeque::new();
            let mut now = start;
            while sent < CHUNKS {
                assert!(now - start < Duration::from_secs(600), "stalled after {sent} chunks");
                while let Some(&(at, value)) = answers.front().filter(|(at, _)| *at <= now) {
                    pacing.answer(value, now.max(at));
                    answers.pop_front();
                }
                let allowance = if paced { pacing.allowance(now) } else { usize::MAX };
                let batch = allowance.min(20).min(CHUNKS - sent);
                sent += batch;
                free = free.max(now) + Duration::from_secs_f64(batch as f64 / self.rate);
                longest_queue = longest_queue.max(free - now);
                if let Some(marker) = pacing.record(batch, now) {
                    markers += 1;
                    answers.extend((self.answer)(marker.creation_time).map(|value| (free + self.delay, value)));
                }
                now += TICK;
            }
            Outcome {
                all_received: free + self.delay - start,
                longest_queue,
                markers,
            }
        }
    }

    #[test]
    fn a_slow_link_gets_a_short_queue_and_is_still_kept_busy() {
        let client = Client {
            rate: 60.0,
            delay: Duration::from_millis(50),
            answer: Some,
        };
        let (paced, before) = (client.load(true), client.load(false));
        assert!(before.longest_queue > Duration::from_secs(10));
        assert!(paced.longest_queue < Duration::from_millis(700), "{:?}", paced.longest_queue);
        assert!(paced.all_received < before.all_received + Duration::from_millis(500), "{:?}", paced.all_received);
        assert!(paced.markers < CHUNKS / 2, "{}", paced.markers);
    }

    #[test]
    fn a_long_but_fast_link_is_not_slowed() {
        let client = Client {
            rate: 1250.0,
            delay: Duration::from_millis(250),
            answer: Some,
        };
        let (paced, before) = (client.load(true), client.load(false));
        assert!(
            paced.all_received < before.all_received + Duration::from_millis(1500),
            "{:?} {:?}",
            paced.all_received,
            before.all_received
        );
    }

    #[test]
    fn a_client_that_never_answers_is_served_without_a_limit_after_a_moment() {
        let client = Client {
            rate: 1250.0,
            delay: Duration::from_millis(20),
            answer: |_| None,
        };
        let (paced, before) = (client.load(true), client.load(false));
        assert!(paced.all_received <= before.all_received + FIRST_PATIENCE + TICK, "{:?} {:?}", paced.all_received, before.all_received);
        assert!(paced.markers < 10, "{}", paced.markers);
    }

    #[test]
    fn a_client_that_stops_answering_is_served_without_a_limit_and_paced_again_once_it_answers() {
        let start = Instant::now();
        let mut pacing = Pacing::default();
        let marker = pacing.record(FIRST_WINDOW, start).unwrap();
        assert_eq!(pacing.allowance(start), 0);
        pacing.answer(marker.creation_time, start + TICK);
        pacing.record(pacing.window, start + TICK).unwrap();
        assert_eq!(pacing.allowance(start + PATIENCE), 0);

        let later = start + PATIENCE + TICK * 2;
        assert_eq!(pacing.allowance(later), usize::MAX);
        let marker = pacing.record(500, later).unwrap();
        assert!(pacing.record(500, later + TICK).is_none());
        assert_eq!(pacing.allowance(later + TICK), usize::MAX);
        pacing.answer(marker.creation_time, later + TICK * 2);
        assert_eq!(pacing.allowance(later + TICK * 2), pacing.step());
        pacing.record(pacing.window, later + TICK * 2).unwrap();
        assert_eq!(pacing.allowance(later + TICK * 3), 0);
    }

    #[test]
    fn answers_in_another_unit_belong_to_the_same_marker() {
        for scale in [
            (|value| Some(value)) as fn(u64) -> Option<u64>,
            |value| Some(value / 1_000_000),
            |value| Some(value / 1000),
            |value| Some(value * 1000),
            |value| Some(value * 1_000_000),
        ] {
            let mut pacing = Pacing::default();
            let now = Instant::now();
            for _ in 0..2000 {
                let marker = pacing.record(1, now).unwrap();
                pacing.answer(scale(marker.creation_time).unwrap(), now);
                assert!(pacing.markers.is_empty());
            }
        }
    }

    #[test]
    fn an_answer_covers_the_markers_before_it_and_a_stray_one_covers_none() {
        let now = Instant::now();
        let mut pacing = Pacing::default();
        let markers: Vec<u64> = (0..3).map(|_| pacing.record(10, now).unwrap().creation_time).collect();
        for stray in [0, 7, u64::MAX, 1_735_300_000_123] {
            pacing.answer(stray, now + TICK);
        }
        assert_eq!((pacing.markers.len(), pacing.allowance(now)), (3, 2));
        pacing.answer(markers[1], now + TICK);
        assert_eq!((pacing.markers.len(), pacing.received), (1, 20));
        pacing.answer(markers[0], now + TICK);
        assert_eq!((pacing.markers.len(), pacing.received), (1, 20));
    }
}
