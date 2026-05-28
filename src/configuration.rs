use std::env;
use std::fs::{exists, read_to_string};
use std::path::{Path, PathBuf};

use anyhow::{Result, anyhow};
use serde::Deserialize;
use toml::from_str;

const DEFAULT_PATH: &str = "/etc/batonpass/server.toml";

#[derive(Deserialize, Debug)]
pub struct Core {
    pub port: u16,
    pub local_only: bool,
    pub primary_admin: String,
    pub client_id: String,
    pub secret: String,
    pub hostname: String,
    pub prefix: String,
    pub offline_video: String,
}

#[derive(Deserialize, Debug)]
pub struct Database {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub database: String,
}

#[derive(Deserialize, Debug)]
pub struct Configuration {
    pub core: Core,
    pub database: Database,
}

pub fn options() -> Result<Configuration> {
    let path = parse_args()?;
    match exists(&path) {
        Ok(true) => parse_config(&path),
        Ok(false) => Err(anyhow!(format!(
            "Unable to open {}: file does not exist",
            path.display()
        ))),
        Err(e) => Err(anyhow!(e)),
    }
}

fn help() -> String {
    "usage: ".to_string()
}

fn parse_args() -> Result<PathBuf> {
    let args: Vec<String> = env::args().collect();

    match args.len() {
        1 => Ok(Path::new(DEFAULT_PATH).to_path_buf()),
        3 => match &args[1][..] {
            "-c" => Ok(Path::new(&args[2].to_string()).to_path_buf()),
            "--config" => Ok(Path::new(&args[2].to_string()).to_path_buf()),
            _ => Err(anyhow!(help())),
        },
        _ => Err(anyhow!(help())),
    }
}

fn parse_config(path: &PathBuf) -> Result<Configuration> {
    let conf = read_to_string(path)?;
    let parsed: Configuration = from_str(conf.as_str())?;
    Ok(parsed)
}
