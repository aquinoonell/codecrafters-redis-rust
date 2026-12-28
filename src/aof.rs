use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::PathBuf;

use crate::config::Config;
use crate::protocol::{array_of_bulk, read_command};

pub struct Aof {
    file: File,
    always: bool,
    dirty: bool,
}

impl Aof {
    /// Creates the directory, file and manifest if needed, then returns the
    /// writer plus every command already stored, for replay.
    pub async fn open(config: &Config) -> io::Result<(Aof, Vec<Vec<String>>)> {
        let dir = PathBuf::from(&config.dir).join(&config.appenddirname);
        fs::create_dir_all(&dir)?;
        let manifest = dir.join(format!("{}.manifest", config.appendfilename));
        if !manifest.exists() {
            let name = format!("{}.1.incr.aof", config.appendfilename);
            OpenOptions::new().create(true).append(true).open(dir.join(&name))?;
            fs::write(&manifest, format!("file {name} seq 1 type i\n"))?;
        }

        let text = fs::read_to_string(&manifest)?;
        let name = text
            .lines()
            .filter_map(|line| {
                let w: Vec<&str> = line.split_whitespace().collect();
                match w[..] {
                    ["file", name, "seq", _, "type", "i"] => Some(name),
                    _ => None,
                }
            })
            .last()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "no incremental AOF in manifest"))?;
        let path = dir.join(name);
        let file = OpenOptions::new().create(true).append(true).open(&path)?;

        let bytes = fs::read(&path)?;
        let mut rest: &[u8] = &bytes;
        let mut commands = Vec::new();
        let mut good = 0;
        while let Ok(Some(cmd)) = read_command(&mut rest).await {
            // A half-written last command must not be replayed.
            let end = bytes.len() - rest.len();
            if bytes[good..end] != array_of_bulk(&cmd)[..] {
                break;
            }
            good = end;
            commands.push(cmd);
        }
        if good < bytes.len() {
            eprintln!("AOF: dropping {} unreadable bytes at the end", bytes.len() - good);
            file.set_len(good as u64)?;
        }

        let always = config.appendfsync == "always";
        Ok((Aof { file, always, dirty: false }, commands))
    }

    pub fn append(&mut self, args: &[String]) -> io::Result<()> {
        self.file.write_all(&array_of_bulk(args))?;
        if self.always {
            self.file.sync_data()?;
        } else {
            self.dirty = true;
        }
        Ok(())
    }

    pub fn sync_if_dirty(&mut self) {
        if std::mem::take(&mut self.dirty) {
            if let Err(e) = self.file.sync_data() {
                eprintln!("AOF sync failed: {e}");
            }
        }
    }
}
