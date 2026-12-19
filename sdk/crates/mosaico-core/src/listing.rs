//! The listing of the stored sequences, one page at a time, with a cursor to go on from where a
//! page ended.

use arrow_flight::{Criteria, FlightInfo};
use futures::Stream;
use prost::{Message, encoding};

use crate::client::MosaicoClient;
use crate::comm::proto;
use crate::error::{Error, ErrorKind, Result};
use crate::read::streamer::until_error;

/// The order of a listing of sequences, always ascending.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SequenceOrder {
    /// By creation time, oldest first. This is the default.
    #[default]
    CreatedAt,
    /// By name.
    Name,
}

/// The position in a listing of sequences after which the next page starts.
///
/// It is returned as [`SequencePage::next_cursor`] and carries the order of its listing. Its
/// bytes are opaque: store them unchanged, for example to resume a listing later, and turn
/// them back into a cursor with [`SequenceCursor::from_bytes`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SequenceCursor(Box<[u8]>);

impl SequenceCursor {
    /// Creates a cursor from the bytes returned by [`Self::as_bytes`] or [`Self::into_bytes`].
    ///
    /// # Errors
    ///
    /// [`ErrorKind::InvalidArgument`] when the bytes are empty or cannot be decoded as a
    /// cursor.
    pub fn from_bytes(bytes: impl Into<Vec<u8>>) -> Result<Self> {
        let bytes = bytes.into();
        match proto::flight::SequenceCursor::decode(bytes.as_slice()) {
            Ok(_) if !bytes.is_empty() => Ok(Self(bytes.into_boxed_slice())),
            _ => Err(Error::invalid_argument("invalid sequence cursor")),
        }
    }

    /// Returns the bytes of the cursor.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Returns the bytes of the cursor, consuming it.
    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.0.into_vec()
    }
}

const LIST_ITEM_CURSOR_FIELD: u32 = 1;
const LIST_COMMAND_CURSOR_FIELD: u32 = 3;

/// Where a page of [`MosaicoClient::list_sequences_page`] starts.
///
/// It converts from a [`SequenceOrder`] and from a [`SequenceCursor`], so either can be passed
/// directly. The default is the first page in order of creation.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum PageStart {
    /// The first page of a listing in the given order.
    First(SequenceOrder),
    /// The page that follows the cursor, in the order of the listing that returned it.
    After(SequenceCursor),
}

impl Default for PageStart {
    fn default() -> Self {
        Self::First(SequenceOrder::CreatedAt)
    }
}

impl From<SequenceOrder> for PageStart {
    fn from(order: SequenceOrder) -> Self {
        Self::First(order)
    }
}

impl From<SequenceCursor> for PageStart {
    fn from(cursor: SequenceCursor) -> Self {
        Self::After(cursor)
    }
}

impl From<&SequenceCursor> for PageStart {
    fn from(cursor: &SequenceCursor) -> Self {
        Self::After(cursor.clone())
    }
}

/// One page of sequence names, returned by [`MosaicoClient::list_sequences_page`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SequencePage {
    /// The sequence names of the page, in the order of the listing.
    pub names: Vec<String>,
    /// The cursor that starts the next page, or `None` on the last page.
    ///
    /// A page that is exactly full still has a cursor, and the next page may then be empty.
    pub next_cursor: Option<SequenceCursor>,
}

/// An async iterator over sequence names, returned by [`MosaicoClient::iter_sequences`].
///
/// It fetches one page at a time: [`Self::next`] sends a request only when the names of the
/// previous page have all been returned. [`Self::into_stream`] turns it into a [`Stream`].
pub struct SequenceNames {
    client: MosaicoClient,
    page_size: u32,
    next: Option<PageStart>,
    names: std::vec::IntoIter<String>,
}

impl std::fmt::Debug for SequenceNames {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SequenceNames")
            .field("page_size", &self.page_size)
            .field("buffered", &self.names.len())
            .finish_non_exhaustive()
    }
}

impl SequenceNames {
    pub(crate) fn new(client: MosaicoClient, page_size: u32, order_by: SequenceOrder) -> Self {
        Self {
            client,
            page_size,
            next: Some(order_by.into()),
            names: Vec::new().into_iter(),
        }
    }

    /// Returns the next sequence name, or `None` once every name has been returned.
    ///
    /// # Errors
    ///
    /// Fails when the request of a page fails, as [`MosaicoClient::list_sequences_page`] does.
    /// Calling `next` again then retries the same page.
    pub async fn next(&mut self) -> Result<Option<String>> {
        loop {
            if let Some(name) = self.names.next() {
                return Ok(Some(name));
            }
            let Some(start) = self.next.clone() else {
                return Ok(None);
            };
            let page = self
                .client
                .list_sequences_page(self.page_size, start)
                .await?;
            self.next = page.next_cursor.map(PageStart::After);
            self.names = page.names.into_iter();
        }
    }

    /// Turns the iterator into a [`Stream`] of names.
    ///
    /// The stream ends after the first error, which is its last item.
    pub fn into_stream(self) -> impl Stream<Item = Result<String>> + Send + 'static {
        until_error(self, |names| Box::pin(names.next()))
    }
}

pub(crate) fn criteria(limit: u32, start: &PageStart) -> Criteria {
    use proto::flight::list_flights_cmd::Start;
    let order = match start {
        PageStart::First(SequenceOrder::CreatedAt) => proto::flight::SequenceOrder::CreatedAt,
        PageStart::First(SequenceOrder::Name) => proto::flight::SequenceOrder::Name,
        PageStart::After(cursor) => {
            let mut expression =
                proto::flight::ListFlightsCmd { limit, start: None }.encode_to_vec();
            encoding::encode_key(
                LIST_COMMAND_CURSOR_FIELD,
                encoding::WireType::LengthDelimited,
                &mut expression,
            );
            encoding::encode_varint(cursor.0.len() as u64, &mut expression);
            expression.extend_from_slice(&cursor.0);
            return Criteria {
                expression: expression.into(),
            };
        }
    };
    let request = proto::flight::ListFlightsCmd {
        limit,
        start: Some(Start::OrderBy(order as i32)),
    };
    Criteria {
        expression: request.encode_to_vec().into(),
    }
}

fn raw_field(mut message: &[u8], field: u32) -> Option<&[u8]> {
    let mut found = None;
    while !message.is_empty() {
        let (tag, wire_type) = encoding::decode_key(&mut message).ok()?;
        if tag == field && wire_type == encoding::WireType::LengthDelimited {
            let len = usize::try_from(encoding::decode_varint(&mut message).ok()?).ok()?;
            let (value, rest) = message.split_at_checked(len)?;
            found = Some(value);
            message = rest;
        } else {
            encoding::skip_field(
                wire_type,
                tag,
                &mut message,
                encoding::DecodeContext::default(),
            )
            .ok()?;
        }
    }
    found
}

pub(crate) fn page_from_infos(infos: Vec<FlightInfo>, limit: u32) -> Result<SequencePage> {
    let is_last = limit == 0 || infos.len() < limit as usize;
    let next_cursor = if is_last {
        None
    } else {
        let last = infos
            .last()
            .map(|info| info.app_metadata.clone())
            .unwrap_or_default();
        let cursor = raw_field(&last, LIST_ITEM_CURSOR_FIELD)
            .and_then(|bytes| SequenceCursor::from_bytes(bytes).ok())
            .ok_or_else(|| Error::new(ErrorKind::Protocol, "sequence listing without a cursor"))?;
        Some(cursor)
    };
    let names = infos
        .into_iter()
        .map(|info| {
            info.flight_descriptor
                .and_then(|descriptor| descriptor.path.into_iter().next())
                .ok_or_else(|| Error::new(ErrorKind::Protocol, "sequence listing without a name"))
        })
        .collect::<Result<_>>()?;
    Ok(SequencePage { names, next_cursor })
}

#[cfg(test)]
mod tests {
    use arrow_flight::FlightDescriptor;
    use proto::flight::sequence_cursor::Key;

    use super::*;

    fn name_cursor(name: &str) -> proto::flight::SequenceCursor {
        proto::flight::SequenceCursor {
            key: Some(Key::Name(name.to_owned())),
        }
    }

    fn created_cursor(ns: i64, id: i32) -> proto::flight::SequenceCursor {
        proto::flight::SequenceCursor {
            key: Some(Key::CreatedAt(proto::flight::SequenceCursorCreatedAt {
                created_at_ns: ns,
                sequence_id: id,
            })),
        }
    }

    fn info(name: &str, cursor: Option<proto::flight::SequenceCursor>) -> FlightInfo {
        let item = proto::flight::SequenceListItemAppMetadata { cursor };
        FlightInfo::new()
            .with_descriptor(FlightDescriptor::new_path(vec![name.to_owned()]))
            .with_app_metadata(item.encode_to_vec())
    }

    fn infos(names: &[&str]) -> Vec<FlightInfo> {
        names
            .iter()
            .map(|name| info(name, Some(name_cursor(name))))
            .collect()
    }

    #[test]
    fn criteria_matches_sdk() {
        let first = criteria(50, &SequenceOrder::CreatedAt.into());
        assert_eq!(&first.expression[..], [0x08, 0x32, 0x10, 0x01]);
        let all = criteria(0, &PageStart::default());
        assert_eq!(&all.expression[..], [0x10, 0x01]);
        let name = criteria(0, &SequenceOrder::Name.into());
        assert_eq!(&name.expression[..], [0x10, 0x02]);
    }

    #[test]
    fn cursor_bytes_unchanged() {
        let bytes = created_cursor(1_700_000_000_000_000_000, 7).encode_to_vec();
        let cursor = SequenceCursor::from_bytes(bytes.clone()).unwrap();
        assert_eq!(cursor.as_bytes(), bytes);
        let sent = criteria(5, &(&cursor).into());
        let request = proto::flight::ListFlightsCmd::decode(sent.expression).unwrap();
        assert_eq!(request.limit, 5);
        let Some(proto::flight::list_flights_cmd::Start::Cursor(sent)) = request.start else {
            panic!("no cursor sent");
        };
        assert_eq!(sent.encode_to_vec(), bytes);
        assert_eq!(cursor.into_bytes(), bytes);
    }

    #[test]
    fn garbage_cursor_refused() {
        let error = SequenceCursor::from_bytes(vec![0xff]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    }

    #[test]
    fn keyless_cursor_refused() {
        let error = SequenceCursor::from_bytes(Vec::new()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    }

    #[test]
    fn short_page_last() {
        let page = page_from_infos(infos(&["a", "b"]), 3).unwrap();
        assert_eq!(page.names, ["a", "b"]);
        assert_eq!(page.next_cursor, None);
    }

    #[test]
    fn full_page_cursor() {
        let page = page_from_infos(infos(&["a", "b"]), 2).unwrap();
        assert_eq!(page.names, ["a", "b"]);
        let cursor = page.next_cursor.unwrap();
        assert_eq!(cursor.as_bytes(), name_cursor("b").encode_to_vec());
    }

    #[test]
    fn unlimited_page_last() {
        let page = page_from_infos(vec![info("a", None)], 0).unwrap();
        assert_eq!(page.names, ["a"]);
        assert_eq!(page.next_cursor, None);
        let empty = page_from_infos(Vec::new(), 2).unwrap();
        assert!(empty.names.is_empty() && empty.next_cursor.is_none());
    }

    #[test]
    fn missing_cursor_protocol() {
        let error = page_from_infos(vec![info("a", None)], 1).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Protocol);
        let keyless = proto::flight::SequenceCursor { key: None };
        let error = page_from_infos(vec![info("a", Some(keyless))], 1).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Protocol);
    }

    #[test]
    fn cursor_unknown_fields_kept() {
        let mut cursor = name_cursor("b").encode_to_vec();
        cursor.extend_from_slice(&[0x48, 0x01]);
        let mut metadata = vec![0x0a, cursor.len() as u8];
        metadata.extend_from_slice(&cursor);
        metadata.extend_from_slice(&[0x28, 0x07]);
        let last = FlightInfo::new()
            .with_descriptor(FlightDescriptor::new_path(vec!["b".to_owned()]))
            .with_app_metadata(metadata);
        let page = page_from_infos(vec![info("a", Some(name_cursor("a"))), last], 2).unwrap();
        let next = page.next_cursor.unwrap();
        assert_eq!(next.as_bytes(), cursor);
        let sent = criteria(5, &(&next).into());
        let mut expected = proto::flight::ListFlightsCmd {
            limit: 5,
            start: None,
        }
        .encode_to_vec();
        expected.push(0x1a);
        expected.push(cursor.len() as u8);
        expected.extend_from_slice(&cursor);
        assert_eq!(&sent.expression[..], expected);
        let request = proto::flight::ListFlightsCmd::decode(sent.expression).unwrap();
        assert_eq!(
            request.start,
            Some(proto::flight::list_flights_cmd::Start::Cursor(name_cursor(
                "b"
            )))
        );
    }

    #[test]
    fn cursor_new_key_accepted() {
        let cursor = SequenceCursor::from_bytes(vec![0x1a, 0x01, b'x']).unwrap();
        assert_eq!(cursor.as_bytes(), [0x1a, 0x01, b'x']);
    }

    #[test]
    fn missing_name_protocol() {
        let error = page_from_infos(vec![FlightInfo::new()], 0).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Protocol);
    }
}
