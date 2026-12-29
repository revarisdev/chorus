use crate::command::command_message::CommandMessage;
use crate::command::command_definition::CommandDefinition;
use crate::command::context::CommandContext;
use crate::command::parameter::{CommandEnum, CommandParameter};
use crate::level::levels;
use crate::registry::WORLDS_DIRECTORY;
use crate::save::{SaveHold, SaveQuery, SavedFile, hold_saves, query_hold, resume_saves};
use crate::values;
use chorus_core::permission::PermissionLevel;
use std::path::Path;
use tracing::warn;

const MODES: CommandEnum = CommandEnum::new("SaveMode", values!["hold", "query", "resume"]);
const NOT_DONE: &str = "A previous save has not been completed.";

pub static SAVE_COMMAND: CommandDefinition = CommandDefinition::new("save", "Saves the level to disk, or holds saving while it is copied", |context, args| {
    match args.string("mode") {
        Some("hold") => hold(context),
        Some("query") => query(context),
        Some("resume") => resume(context),
        _ => save(context),
    }
})
.permission(PermissionLevel::Admin)
.overloads(crate::overloads![[CommandParameter::enumeration("mode", MODES).optional()]]);

fn save(context: &mut CommandContext) -> Result<(), CommandMessage> {
    if crate::save::gameplay_mode(context.world()) {
        crate::save::request_checkpoint(context.world_mut());
        context.reply("Checkpoint requested for the end of the tick; completion is recorded in the server log.");
        return Ok(());
    }
    if !crate::actor::storage::save_all_actors(context.world_mut()) {
        return Err("Actor storage refused a save; the world is not fully saved to disk".into());
    }
    context.world_mut().trigger(crate::save::LevelSaving);
    if levels::default_level(context.world()).storage().is_none() {
        return Err("this level is not saved to disk".into());
    }
    let saved = levels::save_levels(context.world_mut());
    if let Some(failure) = levels::write_failures(context.world()).first() {
        return Err(format!("The world is not being written to disk: {failure}").into());
    }
    context.reply(format!("Saving {saved} chunks"));
    Ok(())
}

fn hold(context: &mut CommandContext) -> Result<(), CommandMessage> {
    if !hold_saves(context.world_mut()) {
        return Err(if context.world().get_resource::<SaveHold>().is_some_and(SaveHold::is_held) {
            "The command is already running"
        } else {
            "The save cannot be held until pending actor storage is ready; retry or check the storage error"
        }.into());
    }
    context.reply("Saving; use save query to check when copying is safe.");
    Ok(())
}

fn query(context: &mut CommandContext) -> Result<(), CommandMessage> {
    match query_hold(context.world()) {
        SaveQuery::Ready(files) => {
            context.reply("Data saved. Files are now ready to be copied.");
            context.reply(file_list(&files));
            Ok(())
        }
        SaveQuery::Failed(error) => {
            warn!("the held save failed: {error}");
            Err(format!("The save failed: {error}").into())
        }
        _ => Err(NOT_DONE.to_owned().into()),
    }
}

fn resume(context: &mut CommandContext) -> Result<(), CommandMessage> {
    if !resume_saves(context.world_mut()) {
        return Err(NOT_DONE.to_owned().into());
    }
    context.reply("Changes to the world are resumed.");
    Ok(())
}

fn file_list(files: &[SavedFile]) -> String {
    files.iter().map(|(path, length)| format!("{}:{length}", listed_path(path))).collect::<Vec<_>>().join(", ")
}

fn listed_path(path: &Path) -> String {
    let relative = match path.strip_prefix(WORLDS_DIRECTORY) {
        Ok(inside) => inside.to_path_buf(),
        Err(_) if path.is_relative() => Path::new("..").join(path),
        Err(_) => return path.display().to_string(),
    };
    relative.components().map(|component| component.as_os_str().to_string_lossy()).collect::<Vec<_>>().join("/")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn files_are_listed_relative_to_the_worlds_directory_with_their_lengths() {
        let files = vec![
            (Path::new(WORLDS_DIRECTORY).join("main").join("db").join("CURRENT"), 16),
            (Path::new(WORLDS_DIRECTORY).join("main").join("level.dat"), 2048),
            (PathBuf::from("plugin.db"), 4096),
        ];
        assert_eq!(file_list(&files), "main/db/CURRENT:16, main/level.dat:2048, ../plugin.db:4096");
    }
}
