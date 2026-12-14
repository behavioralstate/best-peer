#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub id: Option<String>,
    pub data: String,
}

pub const STREAM_CAP: usize = 1 << 20;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Overflow;

impl std::fmt::Display for Overflow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the platform sent a line or an event past {} MiB, so the node dropped the stream",
            STREAM_CAP >> 20
        )
    }
}

#[derive(Default)]
pub struct Sse {
    id: Option<String>,
    data: Vec<String>,
    data_len: usize,
    buffer: Vec<u8>,
}

impl Sse {
    pub fn feed(&mut self, bytes: &[u8]) -> Result<Vec<Message>, Overflow> {
        let mut told = Vec::new();
        for piece in bytes.split_inclusive(|b| *b == b'\n') {
            if self.buffer.len() + piece.len() > STREAM_CAP + 2 {
                self.forget();
                return Err(Overflow);
            }
            self.buffer.extend_from_slice(piece);
            if self.buffer.last() != Some(&b'\n') {
                continue;
            }
            let line = std::mem::take(&mut self.buffer);
            let line = String::from_utf8_lossy(&line[..line.len() - 1]);
            if let Some(m) = self.line(line.strip_suffix('\r').unwrap_or(&line))? {
                told.push(m);
            }
        }
        Ok(told)
    }

    fn forget(&mut self) {
        *self = Self::default();
    }

    fn line(&mut self, line: &str) -> Result<Option<Message>, Overflow> {
        if line.is_empty() {
            let id = self.id.take();
            self.data_len = 0;
            if self.data.is_empty() {
                return Ok(None);
            }
            let data = std::mem::take(&mut self.data).join("\n");
            return Ok(Some(Message { id, data }));
        }
        if line.starts_with(':') {
            return Ok(None);
        }
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "id" => self.id = Some(value.to_string()),
            "data" => {
                self.data_len += value.len() + 1;
                if self.data_len > STREAM_CAP {
                    self.forget();
                    return Err(Overflow);
                }
                self.data.push(value.to_string());
            }
            _ => {}
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_are_read_with_their_ids_across_chunks_and_comments_are_passed_over() {
        let mut sse = Sse::default();
        assert!(sse.feed(b": listening on account-1\n\n").unwrap().is_empty());
        assert!(sse.feed(b"id: 7\r\nda").unwrap().is_empty());
        let told = sse
            .feed(b"ta: {\"type\":\"JobPlaced\"}\r\n\r\n: keepalive\n\nid:8\ndata:a\ndata: b\n\n")
            .unwrap();
        assert_eq!(
            told,
            vec![
                Message {
                    id: Some("7".into()),
                    data: "{\"type\":\"JobPlaced\"}".into()
                },
                Message {
                    id: Some("8".into()),
                    data: "a\nb".into()
                },
            ]
        );
        assert!(
            sse.feed(b"data: unfinished\n").unwrap().is_empty(),
            "an event is told at its blank line"
        );
    }

    #[test]
    fn a_line_past_the_cap_is_an_overflow_before_the_buffer_holds_more_than_the_cap() {
        let mut sse = Sse::default();
        let chunk = vec![b'a'; 64 << 10];
        let mut fed = 0;
        let overflowed = loop {
            match sse.feed(&chunk) {
                Ok(told) => assert!(told.is_empty()),
                Err(o) => break o,
            }
            assert!(sse.buffer.len() <= STREAM_CAP + 2);
            fed += chunk.len();
            assert!(fed <= STREAM_CAP, "no overflow after {fed} bytes");
        };
        assert_eq!(overflowed, Overflow);
        assert!(sse.buffer.is_empty() && sse.data.is_empty());
        let mut one_chunk = Sse::default();
        let mut line = vec![b'a'; STREAM_CAP + 3];
        line.push(b'\n');
        assert_eq!(one_chunk.feed(&line), Err(Overflow));
        assert!(one_chunk.buffer.is_empty());
    }

    #[test]
    fn an_event_whose_data_lines_add_up_past_the_cap_is_an_overflow() {
        let mut sse = Sse::default();
        let line = format!("data: {}\n", "a".repeat(1000));
        let mut overflowed = false;
        for _ in 0..(STREAM_CAP / 1000 + 2) {
            if sse.feed(line.as_bytes()).is_err() {
                overflowed = true;
                break;
            }
        }
        assert!(overflowed);
        assert!(sse.data.is_empty() && sse.data_len == 0);
    }

    #[test]
    fn a_line_and_an_event_at_the_cap_are_read() {
        let mut sse = Sse::default();
        let value = "a".repeat(STREAM_CAP - "data: ".len());
        let told = sse.feed(format!("data: {value}\r\n\n").as_bytes()).unwrap();
        assert_eq!(told.len(), 1);
        assert_eq!(told[0].data, value);
    }
}
