use bevy_app::{App, AppExit};
use chorus::DefaultPlugins;

fn main() -> AppExit {
    App::new().add_plugins(DefaultPlugins).run()
}
