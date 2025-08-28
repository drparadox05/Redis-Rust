use std::collections::HashMap;
use std::env;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex, RwLock};
use std::thread;
use std::time::{Duration, Instant};

enum ValueType {
    String(String),
    Stream(Vec<StreamEntry>),
}

#[derive(Clone)]
struct StreamEntry {
    id: String,
    fields: Vec<(String, String)>,
}

struct ValueEntry {
    value_type: ValueType,
    expires_at: Option<Instant>,
}

struct Config {
    dir: String,
    dbfilename: String,
    is_replica: bool,
    master_host: Option<String>,
    master_port: Option<u16>,
}

struct ReplicaInfo {
    stream: TcpStream,
    offset: usize,
    last_ack_time: Instant,
}

type Db = Arc<Mutex<HashMap<String, ValueEntry>>>;
type ConfigRef = Arc<Config>;
type ReplicaInfos = Arc<RwLock<Vec<ReplicaInfo>>>;
type Offset = Arc<Mutex<usize>>;

fn load_rdb_file(db: &Db, path: &str) {
    if let Ok(mut file) = File::open(path) {
        let mut buf = Vec::new();
        if let Ok(_) = file.read_to_end(&mut buf) {
            parse_rdb(&buf, db);
        }
    } else {
        println!("Could not open RDB file at {}", path);
    }
}

fn read_length(data: &[u8]) -> (usize, usize, bool) {
    let first = data[0];
    match first >> 6 {
        // bitwise right shift
        0b00 => (first as usize & 0x3F, 1, false),
        0b01 => {
            let val = (((first & 0x3F) as usize) << 8) | (data[1] as usize);
            (val, 2, false)
        }
        0b10 => {
            let val = ((data[1] as usize) << 24)
                | ((data[2] as usize) << 16)
                | ((data[3] as usize) << 8)
                | (data[4] as usize);
            (val, 5, false)
        }
        0b11 => {
            let enc_type = first & 0x3F;
            (enc_type as usize, 1, true)
        }
        _ => panic!("Unsupported string encoding (0b11)"),
    }
}

fn read_string(data: &[u8]) -> (String, usize) {
    let (len_or_type, offset, is_encoded) = read_length(data);

    // `from_utf8_lossy` Converts a slice of bytes to a string, including invalid characters.
    if !is_encoded {
        let str_start = offset;
        let str_end = str_start + len_or_type;
        let s = String::from_utf8_lossy(&data[str_start..str_end]).to_string();
        return (s, str_end);
    }

    match len_or_type {
        0x00 => {
            let val = data[offset] as i8;
            (val.to_string(), offset + 1)
        }
        0x01 => {
            let val = i16::from_le_bytes([data[offset], data[offset + 1]]);
            (val.to_string(), offset + 2)
        }
        0x02 => {
            let val = i32::from_le_bytes([
                data[offset],
                data[offset + 1],
                data[offset + 2],
                data[offset + 3],
            ]);
            (val.to_string(), offset + 4)
        }
        0x03 => {
            panic!("LZF-compressed strings not supported");
        }
        _ => {
            panic!("Unknown special string encoding type: 0x{:X}", len_or_type);
        }
    }
}

fn current_unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn current_unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn parse_rdb(data: &[u8], db: &Db) {
    let mut i = 0;
    if data.len() < 9 || &data[0..5] != b"REDIS" {
        println!("Invalid RDB file format");
        return;
    }
    i += 9;

    while i < data.len() {
        match data[i] {
            0xFA => {
                i += 1;
                let (name, ni) = read_string(&data[i..]);
                i += ni;
                let (value, vi) = read_string(&data[i..]);
                i += vi;
                println!("Metadata: {} = {}", name, value);
            }
            0xFE => {
                i += 1;
                let (db_index, ni, _) = read_length(&data[i..]);
                println!("Database index: {}", db_index);
                i += ni;
            }
            0xFB => {
                i += 1;
                let (_, ni, _) = read_length(&data[i..]);
                i += ni;
                let (_, ei, _) = read_length(&data[i..]);
                i += ei;
            }
            0xFC | 0xFD => {
                let is_millis = data[i] == 0xFC;
                i += 1;

                let expiry = if is_millis {
                    let ts = u64::from_le_bytes(data[i..i + 8].try_into().unwrap());
                    i += 8;
                    Some(
                        Instant::now()
                            + Duration::from_millis(ts.saturating_sub(current_unix_millis())),
                    )
                } else {
                    let ts = u32::from_le_bytes(data[i..i + 4].try_into().unwrap()) as u64;
                    i += 4;
                    Some(
                        Instant::now()
                            + Duration::from_secs(ts.saturating_sub(current_unix_secs())),
                    )
                };

                if data[i] != 0x00 {
                    println!("Unsupported value type 0x{:X} after expiry", data[i]);
                    break;
                }

                i += 1;
                let (key, ki) = read_string(&data[i..]);
                i += ki;
                let (value, vi) = read_string(&data[i..]);
                i += vi;

                db.lock().unwrap().insert(
                    key,
                    ValueEntry {
                        value_type: ValueType::String(value),
                        expires_at: expiry,
                    },
                );
            }
            0x00 => {
                i += 1;
                let (key, ki) = read_string(&data[i..]);
                i += ki;
                let (value, vi) = read_string(&data[i..]);
                i += vi;
                db.lock().unwrap().insert(
                    key,
                    ValueEntry {
                        value_type: ValueType::String(value),
                        expires_at: None,
                    },
                );
            }
            0xFF => break,
            _ => {
                println!("Unknown type prefix: 0x{:X}", data[i]);
                break;
            }
        }
    }
}

fn parse_id(id: &str) -> Result<(u64, u64), String> {
    let parts: Vec<&str> = id.split('-').collect();
    if parts.len() != 2 {
        return Err("Invalid ID format".to_string());
    }
    let ms = parts[0]
        .parse::<u64>()
        .map_err(|_| "Invalid millisecondsTime".to_string())?;
    let seq = parts[1]
        .parse::<u64>()
        .map_err(|_| "Invalid sequenceNumber".to_string())?;
    Ok((ms, seq))
}

fn parse_id_with_auto_seq(id: &str) -> Result<(u64, Option<u64>), String> {
    if id == "*" {
        return Ok((current_unix_millis(), None));
    }
    let parts: Vec<&str> = id.split('-').collect();
    if parts.len() != 2 {
        return Err("Invalid ID format".to_string());
    }
    let ms: u64;
    if parts[0] == "*" {
        ms = current_unix_millis();
    } else {
        ms = parts[0]
            .parse::<u64>()
            .map_err(|_| "Invalid millisecondsTime".to_string())?;
    }
    if parts[1] == "*" {
        Ok((ms, None))
    } else {
        let seq = parts[1]
            .parse::<u64>()
            .map_err(|_| "Invalid sequenceNumber".to_string())?;
        Ok((ms, Some(seq)))
    }
}

fn get_next_sequence_number(stream_entries: &[StreamEntry], ms: u64) -> u64 {
    let mut max_seq = None;
    for entry in stream_entries {
        if let Ok((entry_ms, entry_seq)) = parse_id(&entry.id) {
            if entry_ms == ms {
                max_seq =
                    Some(max_seq.map_or(entry_seq, |current_max: u64| current_max.max(entry_seq)));
            }
        }
    }

    match max_seq {
        Some(seq) => seq + 1,
        None => {
            if ms == 0 {
                1
            } else {
                0
            }
        }
    }
}

fn handle_client(mut stream: TcpStream, db: Db, config: ConfigRef, replica_infos: ReplicaInfos) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut master_offset = 0usize;

    loop {
        let mut line = String::new();

        if reader.read_line(&mut line).unwrap() == 0 {
            break;
        }
        if !line.starts_with("*") {
            println!("Invalid command: {}", line);
            continue;
        }

        let size = line[1..].trim().parse().unwrap_or(0);
        let mut args: Vec<String> = Vec::with_capacity(size);

        for _ in 0..size {
            line.clear();
            if reader.read_line(&mut line).unwrap() == 0 {
                println!("Client Disconnected!");
                break;
            }

            if !line.starts_with("$") {
                continue;
            }

            let arg_size = line[1..].trim().parse().unwrap_or(0);
            let mut buf = vec![0u8; arg_size + 2];
            reader.read_exact(&mut buf).unwrap();
            args.push(String::from_utf8_lossy(&buf[..arg_size]).to_string());
        }

        if args.is_empty() {
            println!("No arguments provided");
            continue;
        }

        let command = args[0].to_uppercase();
        match command.as_str() {
            "PING" => {
                stream.write_all(b"+PONG\r\n").unwrap();
            }
            "ECHO" if args.len() > 1 => {
                let response = format!("${}\r\n{}\r\n", args[1].len(), args[1]);
                stream.write_all(response.as_bytes()).unwrap();
            }
            "SET" if args.len() >= 3 => {
                let key = args[1].clone();
                let value = args[2].clone();
                let mut expires_at: Option<Instant> = None;
                let mut i = 3;
                while i < args.len() {
                    if args[i].to_uppercase() == "PX" && i + 1 < args.len() {
                        if let Ok(ms) = args[i + 1].parse::<u64>() {
                            expires_at = Some(Instant::now() + Duration::from_millis(ms));
                            i += 2;
                        }
                    } else {
                        i += 1;
                    }
                }
                let entry = ValueEntry {
                    value_type: ValueType::String(value.clone()),
                    expires_at,
                };
                db.lock().unwrap().insert(key.clone(), entry);
                stream.write_all(b"+OK\r\n").unwrap();
                let payload = format!(
                    "*3\r\n$3\r\nSET\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
                    key.len(),
                    key,
                    value.len(),
                    value
                );
                master_offset += payload.len();
                let mut replica_infos_guard = replica_infos.write().unwrap();
                replica_infos_guard.retain_mut(|replica_info| {
                    match replica_info.stream.write_all(payload.as_bytes()) {
                        Ok(_) => true,
                        Err(_) => false,
                    }
                });
            }
            "GET" if args.len() > 1 => {
                let key = &args[1];
                let map = db.lock().unwrap();
                if let Some(entry) = map.get(key) {
                    if let Some(expiry) = entry.expires_at {
                        if Instant::now() > expiry {
                            stream.write_all(b"$-1\r\n").unwrap();
                            continue;
                        }
                    }
                    let response = match &entry.value_type {
                        ValueType::String(value) => format!("${}\r\n{}\r\n", value.len(), value),
                        ValueType::Stream(_) => String::from("$-1\r\n"),
                    };
                    stream.write_all(response.as_bytes()).unwrap();
                } else {
                    stream.write_all(b"$-1\r\n").unwrap();
                }
            }
            "CONFIG" if args.len() == 3 && args[1].to_uppercase() == "GET" => {
                let param = args[2].as_str();
                match param {
                    "dir" => {
                        let response = format!(
                            "*2\r\n$3\r\ndir\r\n${}\r\n{}\r\n",
                            config.dir.len(),
                            config.dir
                        );
                        stream.write_all(response.as_bytes()).unwrap();
                    }
                    "dbfilename" => {
                        let response = format!(
                            "*2\r\n$10\r\ndbfilename\r\n${}\r\n{}\r\n",
                            config.dbfilename.len(),
                            config.dbfilename
                        );
                        stream.write_all(response.as_bytes()).unwrap();
                    }
                    _ => {
                        let response =
                            format!("-ERR unsupported CONFIG GET parameter '{}'\r\n", param);
                        stream.write_all(response.as_bytes()).unwrap();
                    }
                }
            }
            "KEYS" if args.len() == 2 && args[1] == "*" => {
                let now = Instant::now();
                let map = db.lock().unwrap();
                let keys: Vec<String> = map
                    .iter()
                    .filter(|(_, v)| v.expires_at.map_or(true, |t| now < t))
                    .map(|(k, _)| k.clone())
                    .collect();
                let mut response = format!("*{}\r\n", keys.len());
                for key in keys {
                    response.push_str(&format!("${}\r\n{}\r\n", key.len(), key));
                }
                stream.write_all(response.as_bytes()).unwrap();
            }
            "INFO" => {
                if args.len() >= 2 && args[1].to_lowercase() == "replication" {
                    let role_str = if config.is_replica { "slave" } else { "master" };
                    let body = format!(
                        "role:{}\r\nmaster_replid:8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb\r\nmaster_repl_offset:0\r\n",
                        role_str
                    );
                    let response = format!("${}\r\n{}\r\n", body.len(), body);
                    stream.write_all(response.as_bytes()).unwrap();
                } else {
                    let body = "role:master\r\nconnected_slaves:0\r\n";
                    let response = format!("${}\r\n{}\r\n", body.len(), body);
                    stream.write_all(response.as_bytes()).unwrap();
                }
            }
            "REPLCONF" if args.len() > 2 => {
                if args.len() == 3 && args[1].to_uppercase() == "ACK" {
                    if let Ok(ack_offset) = args[2].parse::<usize>() {
                        let mut replica_infos_guard = replica_infos.write().unwrap();
                        for replica_info in replica_infos_guard.iter_mut() {
                            if replica_info.offset < ack_offset {
                                replica_info.offset = ack_offset;
                                replica_info.last_ack_time = Instant::now();
                                break;
                            }
                        }
                    }
                } else {
                    stream.write_all(b"+OK\r\n").unwrap();
                }
            }
            "PSYNC" if args.len() > 1 => {
                let response =
                    format!("+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n");
                stream.write_all(response.as_bytes()).unwrap();
                let empty_rdb_file = "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2";
                let rdb_bytes = hex::decode(empty_rdb_file).unwrap();
                let header = format!("${}\r\n", rdb_bytes.len());
                stream.write_all(header.as_bytes()).unwrap();
                stream.write_all(&rdb_bytes).unwrap();
                let replica_info = ReplicaInfo {
                    stream: stream.try_clone().unwrap(),
                    offset: 0,
                    last_ack_time: Instant::now(),
                };
                replica_infos.write().unwrap().push(replica_info);
            }
            "WAIT" if args.len() >= 3 => {
                let expected_replicas = args[1].parse::<usize>().unwrap_or(0);
                let timeout_ms = args[2].parse::<u64>().unwrap_or(0);
                let ack_count = handle_wait_command(
                    &replica_infos,
                    expected_replicas,
                    timeout_ms,
                    master_offset,
                );
                let response = format!(":{}\r\n", ack_count);
                stream.write_all(response.as_bytes()).unwrap();
            }
            "TYPE" if args.len() > 1 => {
                let key = &args[1];
                let map = db.lock().unwrap();
                if let Some(entry) = map.get(key) {
                    if let Some(expiry) = entry.expires_at {
                        if Instant::now() > expiry {
                            stream.write_all(b"+none\r\n").unwrap();
                            continue;
                        }
                    }
                    let value_type = match &entry.value_type {
                        ValueType::String(_) => "string",
                        ValueType::Stream(_) => "stream",
                    };
                    let response = format!("+{}\r\n", value_type);
                    stream.write_all(response.as_bytes()).unwrap();
                } else {
                    stream.write_all(b"+none\r\n").unwrap();
                }
            }
            "XADD" if args.len() >= 5 && (args.len() - 3) % 2 == 0 => {
                let key = args[1].clone();
                let id_str = args[2].clone();
                let mut fields = Vec::new();
                let (ms, seq_opt) = match parse_id_with_auto_seq(&id_str) {
                    Ok(parsed) => parsed,
                    Err(e) => {
                        let response = format!("-ERR {}\r\n", e);
                        stream.write_all(response.as_bytes()).unwrap();
                        continue;
                    }
                };

                if ms == 0 && seq_opt == Some(0) {
                    let response = "-ERR The ID specified in XADD must be greater than 0-0\r\n";
                    stream.write_all(response.as_bytes()).unwrap();
                    continue;
                }
                for i in (3..args.len()).step_by(2) {
                    fields.push((args[i].clone(), args[i + 1].clone()));
                }
                let mut map = db.lock().unwrap();
                let actual_id = if let Some(entry) = map.get_mut(&key) {
                    match &mut entry.value_type {
                        ValueType::Stream(ref mut stream_entries) => {
                            let final_seq = match seq_opt {
                                Some(seq) => {
                                    if let Some(last_entry) = stream_entries.last() {
                                        let last_id = parse_id(&last_entry.id).unwrap();
                                        if (ms, seq) <= last_id {
                                            let response = "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
                                            stream.write_all(response.as_bytes()).unwrap();
                                            continue;
                                        }
                                    }
                                    seq
                                }
                                None => get_next_sequence_number(stream_entries, ms),
                            };

                            let actual_id = format!("{}-{}", ms, final_seq);
                            let new_entry = StreamEntry {
                                id: actual_id.clone(),
                                fields,
                            };
                            stream_entries.push(new_entry);
                            actual_id
                        }
                        _ => {
                            let response = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
                            stream.write_all(response.as_bytes()).unwrap();
                            continue;
                        }
                    }
                } else {
                    let final_seq = match seq_opt {
                        Some(seq) => seq,
                        None => {
                            if ms == 0 {
                                1
                            } else {
                                0
                            }
                        }
                    };

                    let actual_id = format!("{}-{}", ms, final_seq);
                    let new_entry = StreamEntry {
                        id: actual_id.clone(),
                        fields,
                    };
                    let new_stream = vec![new_entry];
                    let new_value_entry = ValueEntry {
                        value_type: ValueType::Stream(new_stream),
                        expires_at: None,
                    };
                    map.insert(key.clone(), new_value_entry);
                    actual_id
                };

                let response = format!("${}\r\n{}\r\n", actual_id.len(), actual_id);
                stream.write_all(response.as_bytes()).unwrap();

                let payload = args
                    .iter()
                    .fold(format!("*{}\r\n", args.len()), |mut acc, arg| {
                        acc.push_str(&format!("${}\r\n{}\r\n", arg.len(), arg));
                        acc
                    });
                master_offset += payload.len();
                let mut replica_infos_guard = replica_infos.write().unwrap();
                replica_infos_guard.retain_mut(|replica_info| {
                    match replica_info.stream.write_all(payload.as_bytes()) {
                        Ok(_) => true,
                        Err(_) => false,
                    }
                });
            }
            "XRANGE" if args.len() == 4 => {
                let key = &args[1];
                let start_id = &args[2];
                let end_id = &args[3];

                let start_tuple = if start_id == "-" {
                    (0, 1)
                } else {
                    match parse_id(start_id) {
                        Ok(t) => t,
                        Err(e) => {
                            let response = format!("-ERR invalid start ID: {}\r\n", e);
                            stream.write_all(response.as_bytes()).unwrap();
                            continue;
                        }
                    }
                };

                let end_tuple = if end_id == "+" {
                    (u64::MAX, u64::MAX)
                } else {
                    match parse_id(end_id) {
                        Ok(t) => t,
                        Err(e) => {
                            let response = format!("-ERR invalid end ID: {}\r\n", e);
                            stream.write_all(response.as_bytes()).unwrap();
                            continue;
                        }
                    }
                };

                let map = db.lock().unwrap();
                if let Some(entry) = map.get(key) {
                    match &entry.value_type {
                        ValueType::Stream(stream_entries) => {
                            let entries_in_range = stream_entries
                                .iter()
                                .skip_while(|entry| parse_id(&entry.id).unwrap() < start_tuple)
                                .take_while(|entry| parse_id(&entry.id).unwrap() <= end_tuple)
                                .collect::<Vec<_>>();
                            let mut response = format!("*{}\r\n", entries_in_range.len());
                            for entry in entries_in_range {
                                response.push_str("*2\r\n");
                                response.push_str(&format!(
                                    "${}\r\n{}\r\n",
                                    entry.id.len(),
                                    entry.id
                                ));
                                let fields_array = entry
                                    .fields
                                    .iter()
                                    .flat_map(|(k, v)| [k, v])
                                    .collect::<Vec<_>>();
                                response.push_str(&format!("*{}\r\n", fields_array.len()));
                                for field in fields_array {
                                    response.push_str(&format!(
                                        "${}\r\n{}\r\n",
                                        field.len(),
                                        field
                                    ));
                                }
                            }
                            stream.write_all(response.as_bytes()).unwrap();
                        }
                        _ => {
                            let response = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
                            stream.write_all(response.as_bytes()).unwrap();
                        }
                    }
                } else {
                    stream.write_all(b"*0\r\n").unwrap();
                }
            }
            "XREAD" if args.len() >= 4 && args.len() % 2 == 0 => {
                let (is_blocking, timeout_ms, keys, ids) = if args[1].to_uppercase() == "BLOCK" {
                    if args.len() < 6 {
                        let response = "-ERR wrong number of arguments for 'XREAD' command\r\n";
                        stream.write_all(response.as_bytes()).unwrap();
                        stream.flush().unwrap();
                        continue;
                    }
                    let timeout = match args[2].parse::<u64>() {
                        Ok(t) => t,
                        Err(_) => {
                            let response = "-ERR invalid timeout value\r\n";
                            stream.write_all(response.as_bytes()).unwrap();
                            stream.flush().unwrap();
                            continue;
                        }
                    };
                    if args[3].to_uppercase() != "STREAMS" {
                        let response =
                            "-ERR syntax error: expected STREAMS after BLOCK timeout\r\n";
                        stream.write_all(response.as_bytes()).unwrap();
                        stream.flush().unwrap();
                        continue;
                    }
                    let num_streams = (args.len() - 4) / 2;
                    let keys = &args[4..4 + num_streams];
                    let ids = &args[4 + num_streams..];
                    (true, timeout, keys, ids)
                } else if args[1].to_uppercase() == "STREAMS" {
                    let num_streams = (args.len() - 2) / 2;
                    let keys = &args[2..2 + num_streams];
                    let ids = &args[2 + num_streams..];
                    (false, 0, keys, ids)
                } else {
                    let response = "-ERR syntax error: expected BLOCK or STREAMS\r\n";
                    stream.write_all(response.as_bytes()).unwrap();
                    stream.flush().unwrap();
                    continue;
                };

                let mut stream_results: Vec<(String, Vec<StreamEntry>)> = Vec::new();
                let start_time = Instant::now();

                let map = db.lock().unwrap();
                let start_tuples: Vec<(u64, u64)> = keys.iter().zip(ids.iter()).map(|(key, start_id)| {
                    if start_id == "$" {
                        if let Some(entry) = map.get(key) {
                            match &entry.value_type {
                                ValueType::Stream(stream_entries) => {
                                    stream_entries
                                        .iter()
                                        .map(|e| parse_id(&e.id).unwrap())
                                        .max()
                                        .unwrap_or((0, 0))
                                }
                                _ => {
                                    let response = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
                                    stream.write_all(response.as_bytes()).unwrap();
                                    stream.flush().unwrap();
                                    (0, 0)
                                }
                            }
                        } else {
                            (0, 0)
                        }
                    } else {
                        match parse_id(start_id) {
                            Ok(t) => t,
                            Err(e) => {
                                let response = format!("-ERR invalid start ID: {}\r\n", e);
                                stream.write_all(response.as_bytes()).unwrap();
                                stream.flush().unwrap();
                                (0, 0)
                            }
                        }
                    }
                }).collect();
                drop(map);

                loop {
                    let map = db.lock().unwrap();
                    stream_results.clear();

                    for ((key, start_tuple), start_id) in
                        keys.iter().zip(start_tuples.iter()).zip(ids.iter())
                    {
                        let mut entries_in_range: Vec<StreamEntry> = Vec::new();
                        if let Some(entry) = map.get(key) {
                            match &entry.value_type {
                                ValueType::Stream(stream_entries) => {
                                    entries_in_range = stream_entries
                                        .iter()
                                        .filter(|e| parse_id(&e.id).unwrap() > *start_tuple)
                                        .cloned()
                                        .collect::<Vec<StreamEntry>>();
                                }
                                _ => {
                                    if start_id != "$" {
                                        let response = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
                                        stream.write_all(response.as_bytes()).unwrap();
                                        stream.flush().unwrap();
                                    }
                                    continue;
                                }
                            }
                        }
                        stream_results.push((key.to_string(), entries_in_range));
                    }

                    if stream_results
                        .iter()
                        .any(|(_, entries)| !entries.is_empty())
                    {
                        let mut response = format!("*{}\r\n", stream_results.len());
                        for (key, entries_in_range) in &stream_results {
                            response.push_str("*2\r\n");
                            response.push_str(&format!("${}\r\n{}\r\n", key.len(), key));
                            response.push_str(&format!("*{}\r\n", entries_in_range.len()));
                            for entry in entries_in_range {
                                response.push_str("*2\r\n");
                                response.push_str(&format!(
                                    "${}\r\n{}\r\n",
                                    entry.id.len(),
                                    entry.id
                                ));
                                let fields_array = entry
                                    .fields
                                    .iter()
                                    .flat_map(|(k, v)| [k, v])
                                    .collect::<Vec<_>>();
                                response.push_str(&format!("*{}\r\n", fields_array.len()));
                                for field in fields_array {
                                    response.push_str(&format!(
                                        "${}\r\n{}\r\n",
                                        field.len(),
                                        field
                                    ));
                                }
                            }
                        }
                        stream.write_all(response.as_bytes()).unwrap();
                        stream.flush().unwrap();
                        break;
                    }

                    if !is_blocking
                        || (timeout_ms != 0
                            && start_time.elapsed().as_millis() >= timeout_ms as u128)
                    {
                        if timeout_ms != 0 {
                            stream.write_all(b"$-1\r\n").unwrap();
                            stream.flush().unwrap();
                        }
                        break;
                    }

                    drop(map);
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
            _ => {
                let response = format!("-ERR unknown command '{}'\r\n", command);
                stream.write_all(response.as_bytes()).unwrap();
            }
        }
    }
}

fn handle_wait_command(
    replica_infos: &ReplicaInfos,
    expected_replicas: usize,
    timeout_ms: u64,
    master_offset: usize,
) -> usize {
    let replica_infos_guard = replica_infos.read().unwrap();
    if master_offset == 0 {
        return replica_infos_guard.len();
    }

    drop(replica_infos_guard);
    let getack_payload = "*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n";

    {
        let mut replica_infos_guard = replica_infos.write().unwrap();
        for replica_info in replica_infos_guard.iter_mut() {
            let _ = replica_info.stream.write_all(getack_payload.as_bytes());
        }
    }

    let start_time = Instant::now();
    let timeout_duration = Duration::from_millis(timeout_ms);

    loop {
        let replica_infos_guard = replica_infos.read().unwrap();
        let ack_count = replica_infos_guard
            .iter()
            .filter(|replica_info| replica_info.offset >= master_offset)
            .count();

        if ack_count >= expected_replicas {
            return ack_count;
        }

        if start_time.elapsed() >= timeout_duration {
            return ack_count;
        }

        drop(replica_infos_guard);
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn handle_master_command(mut reader: BufReader<&mut TcpStream>, db: Db, offset: Offset) {
    let mut buffer = Vec::new();

    loop {
        buffer.clear();
        let offset_before_command = *offset.lock().unwrap();
        let mut total_bytes = 0;

        if let Ok(bytes_read) = reader.read_until(b'\n', &mut buffer) {
            if bytes_read == 0 {
                println!("Master Disconnected!");
                break;
            }
            total_bytes += bytes_read;

            let line = String::from_utf8_lossy(&buffer);
            if !line.starts_with('*') {
                continue;
            }

            let size = line[1..].trim().parse().unwrap_or(0);
            let mut args: Vec<String> = Vec::with_capacity(size);

            for _ in 0..size {
                buffer.clear();
                if let Ok(bytes) = reader.read_until(b'\n', &mut buffer) {
                    if bytes == 0 {
                        break;
                    }
                    total_bytes += bytes;
                } else {
                    break;
                }

                let line = String::from_utf8_lossy(&buffer);
                if !line.starts_with('$') {
                    continue;
                }

                let arg_size = line[1..].trim().parse().unwrap_or(0);
                let mut buf = vec![0u8; arg_size + 2];
                if let Ok(()) = reader.read_exact(&mut buf) {
                    total_bytes += buf.len();
                } else {
                    break;
                }

                args.push(String::from_utf8_lossy(&buf[..arg_size]).to_string());
            }

            if args.is_empty() {
                continue;
            }

            let command = args[0].to_uppercase();
            match command.as_str() {
                "SET" if args.len() >= 3 => {
                    let key = args[1].clone();
                    let value = args[2].clone();
                    let mut expires_at: Option<Instant> = None;
                    let mut i = 3;
                    while i < args.len() {
                        if args[i].to_uppercase() == "PX" && i + 1 < args.len() {
                            if let Ok(ms) = args[i + 1].parse::<u64>() {
                                expires_at = Some(Instant::now() + Duration::from_millis(ms));
                                i += 2;
                            }
                        } else {
                            i += 1;
                        }
                    }
                    let entry = ValueEntry {
                        value_type: ValueType::String(value),
                        expires_at,
                    };
                    db.lock().unwrap().insert(key, entry);
                }
                "REPLCONF"
                    if args.len() == 3 && args[1].to_uppercase() == "GETACK" && args[2] == "*" =>
                {
                    let current_offset = offset_before_command;
                    let ack_res = format!(
                        "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n${}\r\n{}\r\n",
                        current_offset.to_string().len(),
                        current_offset
                    );
                    if let Err(e) = reader.get_mut().write_all(ack_res.as_bytes()) {
                        eprintln!("Failed to send REPLCONF ACK: {}", e);
                    } else {
                        println!("Sent REPLCONF ACK {}", current_offset);
                    }
                }
                _ => {
                    println!("Unknown master command!: {}", command);
                }
            }
            *offset.lock().unwrap() += total_bytes;
        }
    }
}

fn main() {
    let mut port = String::from("6379");
    let db: Db = Arc::new(Mutex::new(HashMap::new()));
    let args: Vec<String> = env::args().collect();
    let mut dir = String::from(".");
    let mut dbfilename = String::from("dump.rdb");
    let mut is_replica: bool = false;
    let mut master_host = None;
    let mut master_port = None;
    let offset: Offset = Arc::new(Mutex::new(0));
    let replica_infos: ReplicaInfos = Arc::new(RwLock::new(Vec::new()));

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--dir" => {
                if i + 1 < args.len() {
                    dir = args[i + 1].clone();
                    i += 1;
                }
            }
            "--dbfilename" => {
                if i + 1 < args.len() {
                    dbfilename = args[i + 1].clone();
                    i += 1;
                }
            }
            "--port" => {
                if i + 1 < args.len() {
                    port = args[i + 1].clone();
                    i += 1;
                }
            }
            "--replicaof" => {
                if i + 1 < args.len() {
                    let parts: Vec<&str> = args[i + 1].split_whitespace().collect();
                    if parts.len() == 2 {
                        is_replica = true;
                        master_host = Some(parts[0].to_string());
                        master_port = Some(parts[1].parse().unwrap());
                    }
                    i += 1;
                }
            }
            _ => {}
        }
        i += 1;
    }

    let config = Arc::new(Config {
        dir,
        dbfilename,
        is_replica,
        master_host,
        master_port,
    });
    let rdb_path = format!("{}/{}", config.dir, config.dbfilename);
    load_rdb_file(&db, &rdb_path);

    if is_replica {
        if let (Some(host), Some(master_port)) = (config.master_host.clone(), config.master_port) {
            let replica_port = port.clone();
            let db_clone = Arc::clone(&db);
            thread::spawn(move || {
                let address = format!("{}:{}", host, master_port);
                match TcpStream::connect(&address) {
                    Ok(mut stream) => {
                        let ping_command = b"*1\r\n$4\r\nPING\r\n";
                        if let Err(e) = stream.write_all(ping_command) {
                            eprintln!("Failed to send PING: {}", e);
                        }
                        let mut reader = BufReader::new(&mut stream);
                        let mut response = String::new();
                        if let Ok(_) = reader.read_line(&mut response) {
                            print!("Master response: {}", response);
                        }

                        if !response.is_empty() {
                            let replconf_1 = format!(
                                "*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n${}\r\n{}\r\n",
                                replica_port.len(),
                                replica_port
                            );
                            if let Err(e) = stream.write_all(replconf_1.as_bytes()) {
                                eprintln!("Failed to send REPLCONF: {}", e);
                            }
                        }
                        let mut reader = BufReader::new(&mut stream);
                        let mut response = String::new();
                        if let Ok(_) = reader.read_line(&mut response) {
                            print!("Master response: {}", response);
                        }

                        if !response.is_empty() {
                            let replconf_2 =
                                "*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n";
                            if let Err(e) = stream.write_all(replconf_2.as_bytes()) {
                                eprintln!("Failed to send REPLCONF ACK: {}", e);
                            }
                        }
                        let mut reader = BufReader::new(&mut stream);
                        let mut response = String::new();
                        if let Ok(_) = reader.read_line(&mut response) {
                            print!("Master response: {}", response);
                        }

                        if !response.is_empty() {
                            let psync = "*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n";
                            if let Err(e) = stream.write_all(psync.as_bytes()) {
                                eprintln!("Failed to send REPLCONF ACK: {}", e);
                            }
                        }
                        let mut reader = BufReader::new(&mut stream);
                        let mut response = String::new();
                        if let Ok(_) = reader.read_line(&mut response) {
                            print!("Master response: {}", response);
                        } else {
                            eprintln!("Failed to read response from master at {}", address);
                        }

                        let mut length_buf = Vec::new();
                        if let Ok(_) = reader.read_until(b'\n', &mut length_buf) {
                            let length_str = String::from_utf8_lossy(&length_buf);
                            if length_str.starts_with('$') {
                                let rdb_len: usize = length_str[1..]
                                    .trim_end_matches("\r\n")
                                    .parse()
                                    .unwrap_or(0);
                                let mut rdb_bytes = vec![0u8; rdb_len];
                                if let Ok(_) = reader.read_exact(&mut rdb_bytes) {
                                    println!("Received RDB file of length: {}", rdb_len);
                                    parse_rdb(&rdb_bytes, &db_clone);
                                }
                            }
                        }

                        handle_master_command(reader, db_clone, offset.clone());
                    }
                    Err(e) => {
                        println!("Failed to connect to master at {}: {}", address, e);
                    }
                }
            });
        }
    }

    let address = format!("127.0.0.1:{}", port);
    let listener = TcpListener::bind(&address).unwrap();
    for stream in listener.incoming() {
        match stream {
            Ok(mut _stream) => {
                println!("accepted new connection");
                let db = Arc::clone(&db);
                let config = Arc::clone(&config);
                let replica_infos_clone = replica_infos.clone();
                thread::spawn(move || {
                    handle_client(_stream, db, config, replica_infos_clone);
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
