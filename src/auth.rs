use sha2::{Digest, Sha256};

use crate::protocol::{bulk, error, simple, Resp};

/// Settings for the single `default` user. No hashes means "nopass".
#[derive(Default)]
pub struct Acl {
    hashes: Vec<String>,
}

fn hash(password: &str) -> String {
    Sha256::digest(password.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

impl Acl {
    pub fn new(requirepass: Option<&str>) -> Self {
        Acl { hashes: requirepass.map(hash).into_iter().collect() }
    }

    pub fn nopass(&self) -> bool {
        self.hashes.is_empty()
    }

    /// AUTH [username] password
    pub fn check(&self, args: &[String]) -> bool {
        let (user, password) = match args {
            [_, p] => ("default", p),
            [_, u, p] => (u.as_str(), p),
            _ => return false,
        };
        user == "default" && (self.nopass() || self.hashes.contains(&hash(password)))
    }

    pub fn command(&mut self, args: &[String]) -> Vec<u8> {
        let sub = args.get(1).map(|s| s.to_uppercase()).unwrap_or_default();
        match (sub.as_str(), args.get(2)) {
            ("WHOAMI", None) => bulk("default"),
            ("GETUSER", Some(user)) if user == "default" => {
                let flags = if self.nopass() { vec![Resp::Bulk("nopass".into())] } else { vec![] };
                let hashes = self.hashes.iter().cloned().map(Resp::Bulk).collect();
                Resp::Array(vec![
                    Resp::Bulk("flags".into()),
                    Resp::Array(flags),
                    Resp::Bulk("passwords".into()),
                    Resp::Array(hashes),
                ])
                .encode()
            }
            ("GETUSER", Some(_)) => Resp::NullArray.encode(),
            ("SETUSER", Some(user)) if user == "default" => {
                for rule in &args[3..] {
                    if let Some(password) = rule.strip_prefix('>') {
                        let h = hash(password);
                        if !self.hashes.contains(&h) {
                            self.hashes.push(h);
                        }
                    } else if rule == "nopass" {
                        self.hashes.clear();
                    } else {
                        return error("ERR Error in ACL SETUSER modifier: unsupported rule");
                    }
                }
                simple("OK")
            }
            _ => error("ERR unsupported ACL subcommand or user"),
        }
    }
}
