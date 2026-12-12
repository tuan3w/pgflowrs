//! Which PostgreSQL types the engine moves in binary, and the text form of
//! everything else.
//!
//! The engine decodes a fixed set of types from the binary wire form (and
//! encodes the same set into it). Every other type — inet, money, bit,
//! tsvector, hstore, enums, ranges, ... — travels in the text form its own
//! input/output functions define: the server renders and parses it, so no
//! type needs a codec here and an extension type whose OID varies per
//! database works like any other.

use serde_json::Value;
use tokio_postgres::types::{Kind, Type};

/// A domain's base type (domains travel in the wire form of their base).
pub fn resolve(mut ty: &Type) -> &Type {
    while let Kind::Domain(base) = ty.kind() {
        ty = base;
    }
    ty
}

/// asyncpg returns the infinite date and timestamps as the extreme Python value
/// (`date.max`, `datetime.min`, ...; a timestamptz stays naive). `raw` is the
/// binary form of a DATE, TIMESTAMP or TIMESTAMPTZ; the answer is the ISO text
/// of that extreme when the value is infinite.
pub fn infinite_temporal(ty: &Type, raw: &[u8]) -> Option<&'static str> {
    let (is_min, is_max, upper, lower) = match *ty {
        Type::DATE => {
            let v = i32::from_be_bytes(raw.try_into().ok()?);
            (v == i32::MIN, v == i32::MAX, "9999-12-31", "0001-01-01")
        }
        Type::TIMESTAMP | Type::TIMESTAMPTZ => {
            let v = i64::from_be_bytes(raw.try_into().ok()?);
            (
                v == i64::MIN,
                v == i64::MAX,
                "9999-12-31T23:59:59.999999",
                "0001-01-01T00:00:00",
            )
        }
        _ => return None,
    };
    if is_max {
        Some(upper)
    } else if is_min {
        Some(lower)
    } else {
        None
    }
}

/// The scalar types with a binary codec in both directions: what a result
/// column or an array element of this type is decoded from, and what a
/// parameter of this type is encoded as, in binary.
pub fn is_binary_scalar(ty: &Type) -> bool {
    matches!(
        *resolve(ty),
        Type::BOOL
            | Type::INT2
            | Type::INT4
            | Type::INT8
            | Type::OID
            | Type::FLOAT4
            | Type::FLOAT8
            | Type::NUMERIC
            | Type::TEXT
            | Type::VARCHAR
            | Type::BPCHAR
            | Type::NAME
            | Type::BYTEA
            | Type::UUID
            | Type::JSON
            | Type::JSONB
            | Type::DATE
            | Type::TIME
            | Type::TIMESTAMP
            | Type::TIMESTAMPTZ
            | Type::INTERVAL
    )
}

/// Whether a value of this type — a result column requested, a parameter
/// declared — moves in binary: a binary scalar, or an array of one (of any
/// dimension: the binary array header carries them). Everything else moves in
/// text.
pub fn is_binary(ty: &Type) -> bool {
    match resolve(ty).kind() {
        Kind::Array(member) => is_binary_scalar(member),
        Kind::Simple => is_binary_scalar(ty),
        _ => false,
    }
}

/// The separator between the elements of an array of `member` in its text
/// form (`pg_type.typdelim`): a comma for every type but `box`.
pub fn array_delimiter(member: &Type) -> u8 {
    if resolve(member).name() == "box" {
        b';'
    } else {
        b','
    }
}

const MAX_DEPTH: usize = 32;

struct Parser<'a> {
    bytes: &'a [u8],
    pos: usize,
    delimiter: u8,
}

fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

impl Parser<'_> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn skip_space(&mut self) {
        while self.peek().is_some_and(is_space) {
            self.pos += 1;
        }
    }

    fn array(&mut self, depth: usize) -> Option<Value> {
        if depth > MAX_DEPTH || self.peek() != Some(b'{') {
            return None;
        }
        self.pos += 1;
        let mut items = Vec::new();
        self.skip_space();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Some(Value::Array(items));
        }
        loop {
            self.skip_space();
            let item = if self.peek() == Some(b'{') {
                self.array(depth + 1)?
            } else {
                self.element()?
            };
            items.push(item);
            self.skip_space();
            match self.peek()? {
                b'}' => {
                    self.pos += 1;
                    return Some(Value::Array(items));
                }
                b if b == self.delimiter => self.pos += 1,
                _ => return None,
            }
        }
    }

    /// One element: a double-quoted string (backslash escapes the next byte)
    /// or a bare run up to the delimiter or the closing brace, whose
    /// unescaped surrounding blanks are not part of it. A bare `NULL`, in
    /// any case, is the null element.
    fn element(&mut self) -> Option<Value> {
        let mut buf: Vec<u8> = Vec::new();
        if self.peek() == Some(b'"') {
            self.pos += 1;
            loop {
                match self.peek()? {
                    b'"' => {
                        self.pos += 1;
                        break;
                    }
                    b'\\' => {
                        self.pos += 1;
                        buf.push(self.peek()?);
                        self.pos += 1;
                    }
                    b => {
                        buf.push(b);
                        self.pos += 1;
                    }
                }
            }
            return String::from_utf8(buf).ok().map(Value::String);
        }
        let mut escaped = false;
        let mut significant = 0;
        while let Some(b) = self.peek() {
            if b == self.delimiter || b == b'}' {
                break;
            }
            if b == b'{' || b == b'"' {
                return None;
            }
            self.pos += 1;
            if b == b'\\' {
                escaped = true;
                buf.push(self.peek()?);
                self.pos += 1;
                significant = buf.len();
            } else {
                buf.push(b);
                if !is_space(b) {
                    significant = buf.len();
                }
            }
        }
        buf.truncate(significant);
        if buf.is_empty() {
            return None;
        }
        if !escaped && buf.eq_ignore_ascii_case(b"null") {
            return Some(Value::Null);
        }
        String::from_utf8(buf).ok().map(Value::String)
    }
}

/// An array in its PostgreSQL text form (`{{1,2},{3,4}}`, `{"a b",NULL}`,
/// `[0:1]={x,y}`) as nested JSON arrays whose elements are strings, nulls for
/// `NULL`. `None` when `text` is not an array literal.
pub fn array_literal_to_json(text: &str, delimiter: u8) -> Option<Value> {
    let mut parser = Parser {
        bytes: text.as_bytes(),
        pos: 0,
        delimiter,
    };
    parser.skip_space();
    if parser.peek() == Some(b'[') {
        while parser.peek()? != b'=' {
            parser.pos += 1;
        }
        parser.pos += 1;
        parser.skip_space();
    }
    let value = parser.array(0)?;
    parser.skip_space();
    (parser.pos == parser.bytes.len()).then_some(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn parse(text: &str) -> Option<Value> {
        array_literal_to_json(text, b',')
    }

    #[test]
    fn infinite_temporal_values_are_the_extreme_python_ones() {
        let date = |v: i32| infinite_temporal(&Type::DATE, &v.to_be_bytes());
        assert_eq!(date(i32::MAX), Some("9999-12-31"));
        assert_eq!(date(i32::MIN), Some("0001-01-01"));
        assert_eq!(date(0), None);
        let stamp = |ty: &Type, v: i64| infinite_temporal(ty, &v.to_be_bytes());
        assert_eq!(stamp(&Type::TIMESTAMP, i64::MAX), Some("9999-12-31T23:59:59.999999"));
        assert_eq!(stamp(&Type::TIMESTAMPTZ, i64::MIN), Some("0001-01-01T00:00:00"));
        assert_eq!(stamp(&Type::TIMESTAMP, 0), None);
        assert_eq!(infinite_temporal(&Type::TEXT, &[0; 8]), None);
        assert_eq!(infinite_temporal(&Type::DATE, &[0; 3]), None);
    }

    #[test]
    fn flat_and_empty() {
        assert_eq!(parse("{}"), Some(json!([])));
        assert_eq!(parse("{a,b,c}"), Some(json!(["a", "b", "c"])));
        assert_eq!(parse(" { a , b } "), Some(json!(["a", "b"])));
    }

    #[test]
    fn nested_dimensions() {
        assert_eq!(parse("{{1,2},{3,4}}"), Some(json!([["1", "2"], ["3", "4"]])));
        assert_eq!(
            parse("{{{a},{b}},{{c},{d}}}"),
            Some(json!([[["a"], ["b"]], [["c"], ["d"]]]))
        );
        assert_eq!(parse("{{mää},{möö}}"), Some(json!([["mää"], ["möö"]])));
    }

    #[test]
    fn quoting_escapes_and_nulls() {
        assert_eq!(
            parse(r#"{"thr'ee","révé 🐍 illé","a \"b\" \\c","x,y","{z}"}"#),
            Some(json!(["thr'ee", "révé 🐍 illé", "a \"b\" \\c", "x,y", "{z}"]))
        );
        assert_eq!(parse(r#"{NULL,"a b",null,"NULL",""}"#), Some(json!([null, "a b", null, "NULL", ""])));
        assert_eq!(parse(r"{a\,b,\NULL}"), Some(json!(["a,b", "NULL"])));
    }

    #[test]
    fn bare_elements_keep_inner_blanks_and_lose_outer_ones() {
        assert_eq!(parse("{ a b , c }"), Some(json!(["a b", "c"])));
        assert_eq!(parse(r"{a\ }"), Some(json!(["a "])));
    }

    #[test]
    fn dimension_decoration_is_skipped() {
        assert_eq!(parse("[0:1]={x,y}"), Some(json!(["x", "y"])));
        assert_eq!(parse("[1:2][1:2]={{1,2},{3,4}}"), Some(json!([["1", "2"], ["3", "4"]])));
    }

    #[test]
    fn other_delimiters() {
        assert_eq!(
            array_literal_to_json("{(1,2),(3,4);(5,6),(7,8)}", b';'),
            Some(json!(["(1,2),(3,4)", "(5,6),(7,8)"]))
        );
    }

    #[test]
    fn malformed_is_none() {
        for text in ["", "a", "{a", "{a,}", "{,a}", "{a b\"c\"}", "{a}}", "{\"a}", "{a;b}x"] {
            assert_eq!(parse(text), None, "{text:?}");
        }
    }

    #[test]
    fn binary_types() {
        assert!(is_binary(&Type::INT4));
        assert!(is_binary(&Type::TEXT_ARRAY));
        assert!(is_binary(&Type::TIMESTAMPTZ_ARRAY));
        for ty in [
            Type::INET,
            Type::CIDR,
            Type::MACADDR,
            Type::MONEY,
            Type::BIT,
            Type::VARBIT,
            Type::TS_VECTOR,
            Type::TSQUERY,
            Type::JSONPATH,
            Type::TIMETZ,
            Type::CHAR,
            Type::REGCLASS,
            Type::INT4_RANGE,
            Type::POINT,
            Type::INET_ARRAY,
            Type::TIMETZ_ARRAY,
            Type::CHAR_ARRAY,
        ] {
            assert!(!is_binary(&ty), "{ty}");
        }
    }

    #[test]
    fn domains_follow_their_base() {
        let over_int = Type::new(
            "positive".into(),
            90_001,
            Kind::Domain(Type::INT4),
            "public".into(),
        );
        assert!(is_binary(&over_int));
        let over_inet = Type::new(
            "addr".into(),
            90_002,
            Kind::Domain(Type::INET),
            "public".into(),
        );
        assert!(!is_binary(&over_inet));
    }
}
