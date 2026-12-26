use std::process::ExitCode;

fn main() -> ExitCode {
    ytmusicfs::cli::main(ytmusicfs::api::ORIGIN, ytmusicfs::skins::MUSEUM)
}
