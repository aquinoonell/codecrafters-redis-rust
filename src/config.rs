#[derive(Clone)]
pub struct Config {
    pub port: u16,
    pub replicaof: Option<(String, u16)>,
    pub dir: String,
    pub dbfilename: String,
    pub requirepass: Option<String>,
    pub appendonly: bool,
    pub appenddirname: String,
    pub appendfilename: String,
    pub appendfsync: String,
}

impl Config {
    pub fn parse() -> Config {
        let mut c = Config {
            port: 6379,
            replicaof: None,
            dir: std::env::current_dir()
                .map(|d| d.display().to_string())
                .unwrap_or_else(|_| ".".into()),
            dbfilename: "dump.rdb".into(),
            requirepass: None,
            appendonly: false,
            appenddirname: "appendonlydir".into(),
            appendfilename: "appendonly.aof".into(),
            appendfsync: "everysec".into(),
        };

        let mut args = std::env::args().skip(1);
        while let Some(flag) = args.next() {
            let Some(v) = args.next() else { break };
            match flag.as_str() {
                "--port" => c.port = v.parse().unwrap_or(c.port),
                // Either one "<host> <port>" argument or two arguments.
                "--replicaof" => {
                    let (host, port) = match v.split_once(' ') {
                        Some((h, p)) => (h.to_string(), p.to_string()),
                        None => (v, args.next().unwrap_or_default()),
                    };
                    c.replicaof = port.parse().ok().map(|p| (host, p));
                }
                "--dir" => c.dir = v,
                "--dbfilename" => c.dbfilename = v,
                "--requirepass" => c.requirepass = Some(v),
                "--appendonly" => c.appendonly = v.eq_ignore_ascii_case("yes"),
                "--appenddirname" => c.appenddirname = v,
                "--appendfilename" => c.appendfilename = v,
                "--appendfsync" => c.appendfsync = v,
                _ => {}
            }
        }
        c
    }
}
