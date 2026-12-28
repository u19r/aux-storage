use std::borrow::Cow;

/// Malformed stored JSON. Item bytes never enter the message.
#[derive(Debug)]
pub(crate) struct MalformedItem;

pub(crate) type ReadResult<T> = Result<T, MalformedItem>;

/// Cursor over stored `DynamoDB` JSON. Every leaf of that form is a string
/// or a `true`/`false` literal, so the reader needs no number parsing.
pub(crate) struct StoredReader<'de> {
    bytes: &'de [u8],
    position: usize,
}

impl<'de> StoredReader<'de> {
    pub(crate) fn new(bytes: &'de [u8], position: usize) -> Self {
        Self { bytes, position }
    }

    pub(crate) fn position(&self) -> usize {
        self.position
    }

    pub(crate) fn set_position(&mut self, position: usize) {
        self.position = position;
    }

    /// The bytes from `start` to the cursor.
    pub(crate) fn slice(&self, start: usize) -> &'de [u8] {
        &self.bytes[start..self.position]
    }

    /// The next significant byte, without consuming it.
    pub(crate) fn peek(&mut self) -> ReadResult<u8> {
        while let Some(&byte) = self.bytes.get(self.position) {
            if !matches!(byte, b' ' | b'\t' | b'\n' | b'\r') {
                return Ok(byte);
            }
            self.position += 1;
        }
        Err(MalformedItem)
    }

    pub(crate) fn consume_byte(&mut self, expected: u8) -> ReadResult<()> {
        if self.peek()? == expected {
            self.position += 1;
            Ok(())
        } else {
            Err(MalformedItem)
        }
    }

    /// Consumes the separator before the next member of an object or array.
    /// Returns false at the closing byte, which it consumes.
    pub(crate) fn next_member(&mut self, is_first: bool, close: u8) -> ReadResult<bool> {
        let byte = self.peek()?;
        if byte == close {
            self.position += 1;
            return Ok(false);
        }
        if !is_first {
            if byte != b',' {
                return Err(MalformedItem);
            }
            self.position += 1;
        }
        Ok(true)
    }

    pub(crate) fn read_bool(&mut self) -> ReadResult<bool> {
        self.peek()?;
        let rest = &self.bytes[self.position..];
        if rest.starts_with(b"true") {
            self.position += 4;
            Ok(true)
        } else if rest.starts_with(b"false") {
            self.position += 5;
            Ok(false)
        } else {
            Err(MalformedItem)
        }
    }

    /// Offset of the next `"` or `\\` at or after `from`.
    fn string_stop(&self, from: usize) -> ReadResult<usize> {
        memchr::memchr2(b'"', b'\\', self.bytes.get(from..).ok_or(MalformedItem)?)
            .map(|offset| from + offset)
            .ok_or(MalformedItem)
    }

    /// Reads a JSON string, borrowing it unless it contains escapes.
    pub(crate) fn read_string(&mut self) -> ReadResult<Cow<'de, str>> {
        self.consume_byte(b'"')?;
        let start = self.position;
        self.position = self.string_stop(start)?;
        if self.bytes[self.position] == b'\\' {
            return self.read_escaped_string(start).map(Cow::Owned);
        }
        let text =
            std::str::from_utf8(&self.bytes[start..self.position]).map_err(|_| MalformedItem)?;
        self.position += 1;
        Ok(Cow::Borrowed(text))
    }

    /// Whether the next string equals `name`, consuming it. Unescaped keys
    /// compare as bytes without UTF-8 validation.
    fn read_key_matches(&mut self, name: &str) -> ReadResult<bool> {
        self.consume_byte(b'"')?;
        let start = self.position;
        let stop = self.string_stop(start)?;
        if self.bytes[stop] == b'"' {
            self.position = stop + 1;
            return Ok(&self.bytes[start..stop] == name.as_bytes());
        }
        self.position = start - 1;
        Ok(self.read_string()? == name)
    }

    #[cold]
    #[inline(never)]
    fn read_escaped_string(&mut self, start: usize) -> ReadResult<String> {
        let mut text = Vec::with_capacity(self.position - start + 16);
        text.extend_from_slice(&self.bytes[start..self.position]);
        loop {
            let byte = *self.bytes.get(self.position).ok_or(MalformedItem)?;
            self.position += 1;
            match byte {
                b'"' => return String::from_utf8(text).map_err(|_| MalformedItem),
                b'\\' => {
                    let escape = *self.bytes.get(self.position).ok_or(MalformedItem)?;
                    self.position += 1;
                    let unescaped = match escape {
                        b'"' => '"',
                        b'\\' => '\\',
                        b'/' => '/',
                        b'b' => '\u{8}',
                        b'f' => '\u{c}',
                        b'n' => '\n',
                        b'r' => '\r',
                        b't' => '\t',
                        b'u' => self.read_unicode_escape()?,
                        _ => return Err(MalformedItem),
                    };
                    text.extend_from_slice(unescaped.encode_utf8(&mut [0; 4]).as_bytes());
                }
                _ => text.push(byte),
            }
        }
    }

    fn read_hex4(&mut self) -> ReadResult<u16> {
        let digits = self
            .bytes
            .get(self.position..self.position + 4)
            .ok_or(MalformedItem)?;
        let digits = std::str::from_utf8(digits).map_err(|_| MalformedItem)?;
        let value = u16::from_str_radix(digits, 16).map_err(|_| MalformedItem)?;
        self.position += 4;
        Ok(value)
    }

    fn read_unicode_escape(&mut self) -> ReadResult<char> {
        let high = self.read_hex4()?;
        let code = if (0xD800..0xDC00).contains(&high) {
            if !self.bytes[self.position..].starts_with(b"\\u") {
                return Err(MalformedItem);
            }
            self.position += 2;
            let low = self.read_hex4()?;
            if !(0xDC00..0xE000).contains(&low) {
                return Err(MalformedItem);
            }
            0x10000 + ((u32::from(high) - 0xD800) << 10) + (u32::from(low) - 0xDC00)
        } else {
            u32::from(high)
        };
        char::from_u32(code).ok_or(MalformedItem)
    }

    /// Skips one JSON value of any kind.
    pub(crate) fn skip_value(&mut self) -> ReadResult<()> {
        match self.peek()? {
            b'"' => self.skip_string(),
            b'{' | b'[' => {
                let mut depth = 0_usize;
                loop {
                    match self.peek()? {
                        b'"' => self.skip_string()?,
                        b'{' | b'[' => {
                            depth += 1;
                            self.position += 1;
                        }
                        b'}' | b']' => {
                            depth -= 1;
                            self.position += 1;
                            if depth == 0 {
                                return Ok(());
                            }
                        }
                        _ => {
                            self.position += self.bytes[self.position..]
                                .iter()
                                .position(|byte| matches!(byte, b'"' | b'{' | b'}' | b'[' | b']'))
                                .ok_or(MalformedItem)?;
                        }
                    }
                }
            }
            _ => {
                while self.bytes.get(self.position).is_some_and(|byte| {
                    !matches!(byte, b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r')
                }) {
                    self.position += 1;
                }
                Ok(())
            }
        }
    }

    fn skip_string(&mut self) -> ReadResult<()> {
        let mut from = self.position + 1;
        loop {
            let stop = self.string_stop(from)?;
            if self.bytes[stop] == b'"' {
                self.position = stop + 1;
                return Ok(());
            }
            from = stop + 2;
        }
    }

    /// Finds a top-level attribute and leaves the cursor at its value.
    pub(crate) fn find_attribute(&mut self, name: &str) -> ReadResult<bool> {
        self.consume_byte(b'{')?;
        let mut is_first = true;
        while self.next_member(std::mem::take(&mut is_first), b'}')? {
            let is_match = self.read_key_matches(name)?;
            self.consume_byte(b':')?;
            if is_match {
                return Ok(true);
            }
            self.skip_value()?;
        }
        Ok(false)
    }
}
