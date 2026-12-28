use crate::db::{next_version, touch, Db, Entry, Value, ZSet};
use crate::protocol::{bulk, error, integer, null_bulk, Resp, WRONGTYPE};
use crate::zset;

const LAT_MIN: f64 = -85.05112878;
const LAT_MAX: f64 = 85.05112878;
const LON_MIN: f64 = -180.0;
const LON_MAX: f64 = 180.0;
const EARTH_RADIUS_M: f64 = 6372797.560856;

fn wrong_args(cmd: &str) -> Vec<u8> {
    error(&format!("ERR wrong number of arguments for '{cmd}' command"))
}

fn interleave64(xlo: u32, ylo: u32) -> u64 {
    const B: [u64; 5] = [
        0x5555555555555555,
        0x3333333333333333,
        0x0F0F0F0F0F0F0F0F,
        0x00FF00FF00FF00FF,
        0x0000FFFF0000FFFF,
    ];
    const S: [u32; 5] = [1, 2, 4, 8, 16];
    let mut x = xlo as u64;
    let mut y = ylo as u64;
    for i in (0..5).rev() {
        x = (x | (x << S[i])) & B[i];
        y = (y | (y << S[i])) & B[i];
    }
    x | (y << 1)
}

fn deinterleave(mut v: u64) -> u32 {
    v &= 0x5555555555555555;
    v = (v | (v >> 1)) & 0x3333333333333333;
    v = (v | (v >> 2)) & 0x0F0F0F0F0F0F0F0F;
    v = (v | (v >> 4)) & 0x00FF00FF00FF00FF;
    v = (v | (v >> 8)) & 0x0000FFFF0000FFFF;
    v = (v | (v >> 16)) & 0x00000000FFFFFFFF;
    v as u32
}

fn geohash_encode(lon: f64, lat: f64) -> u64 {
    let lat_offset = (lat - LAT_MIN) / (LAT_MAX - LAT_MIN);
    let lon_offset = (lon - LON_MIN) / (LON_MAX - LON_MIN);
    let scale = (1u64 << 26) as f64;
    let lat_bits = (lat_offset * scale) as u32;
    let lon_bits = (lon_offset * scale) as u32;
    interleave64(lat_bits, lon_bits)
}

fn geohash_decode(bits: u64) -> (f64, f64) {
    let lat_bits = deinterleave(bits);
    let lon_bits = deinterleave(bits >> 1);
    let scale = (1u64 << 26) as f64;
    let lat_min = LAT_MIN + (lat_bits as f64 / scale) * (LAT_MAX - LAT_MIN);
    let lat_max = LAT_MIN + ((lat_bits + 1) as f64 / scale) * (LAT_MAX - LAT_MIN);
    let lon_min = LON_MIN + (lon_bits as f64 / scale) * (LON_MAX - LON_MIN);
    let lon_max = LON_MIN + ((lon_bits + 1) as f64 / scale) * (LON_MAX - LON_MIN);
    ((lon_min + lon_max) / 2.0, (lat_min + lat_max) / 2.0)
}

fn haversine_m(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
    let lat1r = lat1.to_radians();
    let lat2r = lat2.to_radians();
    let u = ((lat2r - lat1r) / 2.0).sin();
    let v = ((lon2.to_radians() - lon1.to_radians()) / 2.0).sin();
    2.0 * EARTH_RADIUS_M * (u * u + lat1r.cos() * lat2r.cos() * v * v).sqrt().asin()
}

fn unit_to_meters(unit: &str, value: f64) -> Option<f64> {
    match unit.to_lowercase().as_str() {
        "m" => Some(value),
        "km" => Some(value * 1000.0),
        "mi" => Some(value * 1609.34),
        "ft" => Some(value * 0.3048),
        _ => None,
    }
}

pub fn geoadd(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() < 5 || (args.len() - 2) % 3 != 0 {
        return wrong_args("geoadd");
    }
    let key = &args[1];
    let mut triples = Vec::new();
    for chunk in args[2..].chunks(3) {
        let (Ok(lon), Ok(lat)) = (chunk[0].parse::<f64>(), chunk[1].parse::<f64>()) else {
            return error("ERR value is not a valid float");
        };
        if !(LON_MIN..=LON_MAX).contains(&lon) || !(LAT_MIN..=LAT_MAX).contains(&lat) {
            return error(&format!(
                "ERR invalid longitude,latitude pair {:.6},{:.6}",
                lon, lat
            ));
        }
        triples.push((lon, lat, chunk[2].clone()));
    }

    let mut map = db.lock().unwrap();
    let entry = map.entry(key.clone()).or_insert_with(|| Entry {
        value: Value::ZSet(ZSet::new()),
        expires_at: None,
        version: next_version(),
    });
    let Value::ZSet(zs) = &mut entry.value else {
        return error(WRONGTYPE);
    };

    let mut added = 0;
    for (lon, lat, member) in triples {
        let score = geohash_encode(lon, lat) as f64;
        if zs.insert(member, score) {
            added += 1;
        }
    }
    touch(&mut map, key);
    integer(added)
}

pub fn geopos(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() < 2 {
        return wrong_args("geopos");
    }
    let Some(members) = zset::zset_members(db, &args[1]) else {
        // Key missing (or wrong type already reported elsewhere): nil per member.
        return Resp::Array(args[2..].iter().map(|_| Resp::NullArray).collect()).encode();
    };
    let entries: Vec<Resp> = args[2..]
        .iter()
        .map(|m| match members.iter().find(|(_, mem)| mem == m) {
            Some((score, _)) => {
                let (lon, lat) = geohash_decode(*score as u64);
                Resp::Array(vec![
                    Resp::Bulk(format!("{:.17}", lon)),
                    Resp::Bulk(format!("{:.17}", lat)),
                ])
            }
            None => Resp::NullArray,
        })
        .collect();
    Resp::Array(entries).encode()
}

pub fn geodist(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() < 4 {
        return wrong_args("geodist");
    }
    let Some(members) = zset::zset_members(db, &args[1]) else {
        return null_bulk();
    };
    let Some((s1, _)) = members.iter().find(|(_, m)| *m == args[2]) else {
        return null_bulk();
    };
    let Some((s2, _)) = members.iter().find(|(_, m)| *m == args[3]) else {
        return null_bulk();
    };
    let (lon1, lat1) = geohash_decode(*s1 as u64);
    let (lon2, lat2) = geohash_decode(*s2 as u64);
    let meters = haversine_m(lon1, lat1, lon2, lat2);
    let unit = args.get(4).map(|s| s.as_str()).unwrap_or("m");
    let Some(divisor) = unit_to_meters(unit, 1.0) else {
        return error("ERR unsupported unit provided. please use m, km, ft, mi");
    };
    bulk(&format!("{:.4}", meters / divisor))
}

pub fn geosearch(args: &[String], db: &Db) -> Vec<u8> {
    // GEOSEARCH key FROMLONLAT lon lat BYRADIUS radius unit [ASC|DESC]
    if args.len() < 7 {
        return wrong_args("geosearch");
    }
    if !args[2].eq_ignore_ascii_case("FROMLONLAT") || !args[5].eq_ignore_ascii_case("BYRADIUS") {
        return error("ERR syntax error");
    }
    let (Ok(lon), Ok(lat)) = (args[3].parse::<f64>(), args[4].parse::<f64>()) else {
        return error("ERR value is not a valid float");
    };
    let Ok(radius) = args[6].parse::<f64>() else {
        return error("ERR value is not a valid float");
    };
    let unit = args.get(7).map(|s| s.as_str()).unwrap_or("m");
    let Some(radius_m) = unit_to_meters(unit, radius) else {
        return error("ERR unsupported unit provided. please use m, km, ft, mi");
    };
    let desc = args.get(8).is_some_and(|s| s.eq_ignore_ascii_case("DESC"));

    let Some(members) = zset::zset_members(db, &args[1]) else {
        return crate::protocol::array_of_bulk(&[]);
    };

    let mut results: Vec<(f64, String)> = members
        .iter()
        .filter_map(|(score, member)| {
            let (mlon, mlat) = geohash_decode(*score as u64);
            let d = haversine_m(lon, lat, mlon, mlat);
            if d <= radius_m {
                Some((d, member.clone()))
            } else {
                None
            }
        })
        .collect();

    results.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
    if desc {
        results.reverse();
    }

    let names: Vec<String> = results.into_iter().map(|(_, m)| m).collect();
    crate::protocol::array_of_bulk(&names)
}
