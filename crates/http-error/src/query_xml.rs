//! XML output for the AWS Query protocols.

/// Writes protocol-owned element names and escapes their text in one buffer.
pub struct QueryXml<const ESCAPE_CARRIAGE_RETURN: bool> {
    buffer: String,
}

impl<const ESCAPE_CARRIAGE_RETURN: bool> QueryXml<ESCAPE_CARRIAGE_RETURN> {
    pub fn new(prefix: &str) -> Self {
        Self {
            buffer: prefix.to_owned(),
        }
    }

    pub fn open_with_namespace(&mut self, name: &str, namespace: &str) {
        self.buffer.push('<');
        self.buffer.push_str(name);
        self.buffer.push_str(" xmlns=\"");
        self.buffer.push_str(namespace);
        self.buffer.push_str("\">");
    }

    pub fn open(&mut self, name: &str) {
        self.buffer.push('<');
        self.buffer.push_str(name);
        self.buffer.push('>');
    }

    pub fn close(&mut self, name: &str) {
        self.buffer.push_str("</");
        self.buffer.push_str(name);
        self.buffer.push('>');
    }

    pub fn empty(&mut self, name: &str) {
        self.buffer.push('<');
        self.buffer.push_str(name);
        self.buffer.push_str("/>");
    }

    pub fn element(&mut self, name: &str, value: &str) {
        self.open(name);
        for character in value.chars() {
            match character {
                '&' => self.buffer.push_str("&amp;"),
                '<' => self.buffer.push_str("&lt;"),
                '>' => self.buffer.push_str("&gt;"),
                '"' => self.buffer.push_str("&quot;"),
                '\'' => self.buffer.push_str("&apos;"),
                // An XML parser turns a literal CR into LF, which changes the
                // SQS body MD5.
                '\r' if ESCAPE_CARRIAGE_RETURN => self.buffer.push_str("&#xD;"),
                other => self.buffer.push(other),
            }
        }
        self.close(name);
    }

    pub fn optional(&mut self, name: &str, value: Option<&str>) {
        if let Some(value) = value {
            self.element(name, value);
        }
    }

    #[must_use]
    pub fn into_string(self) -> String {
        self.buffer
    }
}
