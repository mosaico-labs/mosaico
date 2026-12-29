//! The upload of a topic: a background task groups the pushed batches into messages, encodes them
//! and sends them to the server.

mod encoder;
mod ipc;
mod pending;
mod schema;

use std::collections::VecDeque;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use arrow_array::{Array, RecordBatch, make_array};
use arrow_flight::{FlightData, FlightDescriptor, SchemaAsIpc};
use arrow_schema::{Schema, SchemaRef};
use futures::future::Either;
use prost::Message;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinHandle;

pub use self::encoder::estimate;
pub(crate) use self::encoder::slice_bytes;
use self::encoder::{Encoder, split};
use self::pending::Pending;
pub(crate) use self::schema::{Conversion, Layout, plain_schema};
use self::schema::{relabel, unmasked_nulls};
use crate::comm::budget::{QUEUE_MESSAGES, WriteBudget, target};
use crate::comm::connection::Connection;
use crate::comm::proto;
use crate::error::{Error, ErrorKind, Result};
use crate::scope::Token;
use crate::write::session::{Interrupter, interrupted_error};
use crate::write::topic::{FlushPolicy, Reporter};

const IN_FLIGHT: usize = 2;
const _: () = assert!(QUEUE_MESSAGES >= IN_FLIGHT + 2);
const PIECE_COST: usize = 256;
const COLUMN_COST: usize = 128;

enum Input {
    Batch(Queued),
    Flush(oneshot::Sender<()>),
    Policy(FlushPolicy),
    Finish,
}

struct Queued {
    batch: RecordBatch,
    bytes: usize,
    cost: usize,
    since: Option<Instant>,
    urgent: bool,
    permit: Permits,
}

struct Permits {
    _topic: OwnedSemaphorePermit,
    _budget: OwnedSemaphorePermit,
}

struct Piece {
    batch: RecordBatch,
    bytes: usize,
    since: Option<Instant>,
    urgent: bool,
}

impl Piece {
    fn cost(&self) -> usize {
        self.bytes + PIECE_COST + COLUMN_COST * self.batch.num_columns()
    }

    fn queued(self, permit: Permits) -> Queued {
        Queued {
            cost: self.cost(),
            batch: self.batch,
            bytes: self.bytes,
            since: self.since,
            urgent: self.urgent,
            permit,
        }
    }
}

enum Frame {
    Data(FlightData, Vec<Permits>, u64),
    End,
}

type Failure = Arc<Mutex<Option<Error>>>;

pub(crate) struct BatchWriter {
    input: Option<mpsc::UnboundedSender<Input>>,
    layout: Arc<Layout>,
    accepted: Option<(SchemaRef, Conversion)>,
    target_bytes: usize,
    queue: Queue,
    unsent: VecDeque<Piece>,
    failure: Failure,
    ended: Arc<AtomicBool>,
    interrupter: Interrupter,
    task: Option<JoinHandle<()>>,
}

impl BatchWriter {
    pub(crate) fn open(
        connection: &Connection,
        reporter: Arc<Reporter>,
        topic_uuid: String,
        schema: &Schema,
        token: Arc<Token>,
        interrupter: Interrupter,
        reset_on_interrupt: bool,
    ) -> Self {
        let limit = reporter.limit();
        let target_bytes = target(limit);
        let options = connection.write_options().clone();
        let layout = Arc::new(Layout::new(schema));
        let schema = layout.schema();
        let descriptor = FlightDescriptor::new_cmd(
            proto::flight::DoPutCmd {
                locator: reporter.locator().to_owned(),
                topic_uuid,
            }
            .encode_to_vec(),
        );
        let header =
            FlightData::from(SchemaAsIpc::new(schema, &options)).with_descriptor(descriptor);
        let (input, receiver) = mpsc::unbounded_channel();
        let budget = connection.write_budget().clone();
        let pressure = budget.pressure();
        let queue = Queue::new(target_bytes, budget);
        let (frames, outgoing) = mpsc::channel(1);
        let failure = Failure::default();
        let encoding = Encoding {
            encoder: Arc::new(Encoder {
                schema: schema.clone(),
                options,
                compressed: connection.compresses_buffers(),
                limit,
            }),
            frames,
            reporter: reporter.clone(),
            interrupter: interrupter.clone(),
            reset_on_interrupt,
        };
        let pending = Pending {
            target: target_bytes,
            policy: FlushPolicy::default(),
            queued: Vec::new(),
            bytes: 0,
            cost: 0,
            rows: 0,
            since: None,
        };
        let encode = encode_loop(receiver, header, pending, encoding, Some(pressure));
        let ended = Arc::new(AtomicBool::new(false));
        let upload = upload(
            connection.long_stream(),
            Outgoing {
                frames: outgoing,
                pressure: Some(connection.write_budget().pressure()),
                held: VecDeque::new(),
                ended: ended.clone(),
                reporter,
            },
        );
        let slot = failure.clone();
        let closing = queue.semaphore.clone();
        let task = tokio::spawn(async move {
            let error = match token
                .run_until_closed(futures::future::try_join(upload, encode))
                .await
            {
                Some(Ok(_)) => None,
                Some(Err(error)) => Some(error),
                None => Some(Error::new(
                    ErrorKind::Closed,
                    "the write session was closed",
                )),
            };
            if let Some(error) = error {
                lock(&slot).get_or_insert(error);
            }
            closing.close();
        });
        Self {
            input: Some(input),
            layout,
            accepted: None,
            target_bytes,
            queue,
            unsent: VecDeque::new(),
            failure,
            ended,
            interrupter,
            task: Some(task),
        }
    }

    pub(crate) fn layout(&self) -> &Arc<Layout> {
        &self.layout
    }

    pub(crate) fn target_bytes(&self) -> usize {
        self.target_bytes
    }

    pub(crate) fn interrupted(&self) -> bool {
        self.interrupter.interrupted()
    }

    pub(crate) fn end_sent(&self) -> Arc<AtomicBool> {
        self.ended.clone()
    }

    pub(crate) fn failed(&self) -> bool {
        lock(&self.failure).is_some()
    }

    pub(crate) async fn enqueue(
        &mut self,
        batch: RecordBatch,
        since: Option<Instant>,
        urgent: bool,
        committed: impl FnOnce(),
    ) -> Result<()> {
        if batch.num_rows() == 0 {
            committed();
            return Ok(());
        }
        self.drain().await?;
        let mut pieces = split(batch, self.target_bytes)
            .into_iter()
            .map(|(batch, bytes)| Piece {
                batch,
                bytes,
                since,
                urgent,
            });
        if let Some(first) = pieces.next() {
            let permit = self.permit(first.cost()).await?;
            self.hand_over(first, permit).await?;
        }
        self.unsent.extend(pieces);
        committed();
        self.drain().await
    }

    pub(crate) async fn drain(&mut self) -> Result<()> {
        while let Some(cost) = self.unsent.front().map(Piece::cost) {
            let permit = self.permit(cost).await?;
            let Some(piece) = self.unsent.pop_front() else {
                break;
            };
            self.hand_over(piece, permit).await?;
        }
        Ok(())
    }

    async fn permit(&mut self, cost: usize) -> Result<Permits> {
        if self.interrupter.interrupted() {
            return Err(interrupted_error());
        }
        let Some(permit) = self.queue.acquire(cost).await else {
            return Err(self.stopped().await);
        };
        if self.interrupter.interrupted() {
            return Err(interrupted_error());
        }
        Ok(permit)
    }

    async fn hand_over(&mut self, piece: Piece, permit: Permits) -> Result<()> {
        if self
            .input()?
            .send(Input::Batch(piece.queued(permit)))
            .is_err()
        {
            return Err(self.stopped().await);
        }
        Ok(())
    }

    pub(crate) async fn flush(&mut self) -> Result<()> {
        self.drain().await?;
        let (done, flushed) = oneshot::channel();
        if self.input()?.send(Input::Flush(done)).is_err() {
            return Err(self.stopped().await);
        }
        match flushed.await {
            Ok(()) if self.interrupter.interrupted() => Err(interrupted_error()),
            Ok(()) => Ok(()),
            Err(_) => Err(self.stopped().await),
        }
    }

    pub(crate) fn set_policy(&self, policy: FlushPolicy) -> Result<()> {
        self.input()?
            .send(Input::Policy(policy))
            .map_err(|_| self.failure())
    }

    async fn stopped(&mut self) -> Error {
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
        self.failure()
    }

    pub(crate) async fn finish(mut self) -> Result<()> {
        if let Some(input) = self.input.take() {
            let _ = input.send(Input::Finish);
        }
        if let Some(task) = self.task.as_mut() {
            let joined = task.await;
            self.task = None;
            joined.map_err(|e| {
                Error::new(ErrorKind::Stream, "topic writer task failed").with_source(e)
            })?;
        }
        match lock(&self.failure).take() {
            Some(error) => Err(error),
            None if self.interrupter.interrupted() => Err(interrupted_error()),
            None => Ok(()),
        }
    }

    pub(crate) async fn conform(&mut self, batch: RecordBatch) -> Result<RecordBatch> {
        let conversion = self.accept(&batch)?;
        self.convert(batch, conversion).await
    }

    pub(crate) fn accept(&mut self, batch: &RecordBatch) -> Result<Conversion> {
        let schema = batch.schema();
        let conversion = match &self.accepted {
            Some((accepted, conversion)) if Arc::ptr_eq(accepted, &schema) => *conversion,
            _ => {
                let conversion = self.layout.check(&schema)?;
                self.accepted = Some((schema, conversion));
                conversion
            }
        };
        self.check_nulls(batch)?;
        Ok(conversion)
    }

    pub(crate) async fn convert(
        &self,
        batch: RecordBatch,
        conversion: Conversion,
    ) -> Result<RecordBatch> {
        let schema = self.layout.schema().clone();
        match conversion {
            Conversion::None => return Ok(batch),
            Conversion::Relabel => {
                let columns: Option<Vec<_>> = batch
                    .columns()
                    .iter()
                    .zip(schema.fields())
                    .map(|(column, field)| relabel(column.to_data(), field.data_type()))
                    .map(|data| data.map(make_array))
                    .collect();
                if let Some(columns) = columns {
                    return RecordBatch::try_new(schema, columns)
                        .map_err(|e| Error::schema("cannot relabel columns").with_source(e));
                }
            }
            Conversion::Cast => {}
        }
        tokio::task::spawn_blocking(move || {
            let columns = batch
                .columns()
                .iter()
                .zip(schema.fields())
                .map(|(column, field)| arrow_cast::cast(column, field.data_type()))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            RecordBatch::try_new(schema, columns)
        })
        .await
        .map_err(|e| Error::new(ErrorKind::Stream, "conversion task failed").with_source(e))?
        .map_err(|e| Error::schema("cannot convert columns to the topic schema").with_source(e))
    }

    pub(crate) fn check_nulls(&self, batch: &RecordBatch) -> Result<()> {
        for (column, field) in batch.columns().iter().zip(self.layout.schema().fields()) {
            if let Some(path) = unmasked_nulls(column.as_ref(), field, None) {
                return Err(Error::schema(format!(
                    "column '{path}' is not nullable but contains nulls"
                )));
            }
        }
        Ok(())
    }

    fn input(&self) -> Result<&mpsc::UnboundedSender<Input>> {
        self.input
            .as_ref()
            .ok_or_else(|| Error::new(ErrorKind::Closed, "topic writer finished"))
    }

    fn failure(&self) -> Error {
        match lock(&self.failure).as_ref() {
            Some(error) => error.duplicate(),
            None => Error::new(ErrorKind::Closed, "topic writer closed"),
        }
    }
}

impl Drop for BatchWriter {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

struct Queue {
    semaphore: Arc<Semaphore>,
    message: usize,
    budget: Arc<WriteBudget>,
}

impl Queue {
    fn new(message: usize, budget: Arc<WriteBudget>) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(message * QUEUE_MESSAGES)),
            message,
            budget,
        }
    }

    async fn acquire(&self, bytes: usize) -> Option<Permits> {
        let permits = u32::try_from(bytes.clamp(1, self.message)).unwrap_or(u32::MAX);
        let topic = self
            .semaphore
            .clone()
            .acquire_many_owned(permits)
            .await
            .ok()?;
        let budget = self.budget.acquire(permits, &self.semaphore).await?;
        Some(Permits {
            _topic: topic,
            _budget: budget,
        })
    }
}

struct Encoding {
    encoder: Arc<Encoder>,
    frames: mpsc::Sender<Frame>,
    reporter: Arc<Reporter>,
    interrupter: Interrupter,
    reset_on_interrupt: bool,
}

impl Encoding {
    async fn send(&self, group: Vec<Queued>) -> Result<bool> {
        if self.interrupter.interrupted() {
            return Ok(true);
        }
        let (batches, permits): (Vec<_>, Vec<_>) = group
            .into_iter()
            .map(|queued| (queued.batch, queued.permit))
            .unzip();
        let worker = self.encoder.clone();
        let (flights, dropped) = tokio::task::spawn_blocking(move || worker.encode_all(batches))
            .await
            .map_err(|e| Error::new(ErrorKind::Stream, "encoding task failed").with_source(e))??;
        let last = flights.len().saturating_sub(1);
        let mut permits = Some(permits);
        for (index, (flight, rows)) in flights.into_iter().enumerate() {
            if self.interrupter.interrupted() {
                break;
            }
            let carried = if index == last {
                permits.take().unwrap_or_default()
            } else {
                Vec::new()
            };
            if self
                .frames
                .send(Frame::Data(flight, carried, rows))
                .await
                .is_err()
            {
                return Ok(false);
            }
        }
        if dropped.count > 0 {
            self.reporter
                .record_dropped(dropped.count, dropped.largest)
                .await;
        }
        Ok(true)
    }
}

enum Event {
    Input(Option<Input>),
    Pressure,
    PressureGone,
}

async fn next_event(
    input: &mut mpsc::UnboundedReceiver<Input>,
    pressure: Option<&mut watch::Receiver<u64>>,
) -> Event {
    let Some(pressure) = pressure else {
        return Event::Input(input.recv().await);
    };
    let changed = pin!(pressure.changed());
    let received = pin!(input.recv());
    match futures::future::select(changed, received).await {
        Either::Left((Ok(()), _)) => Event::Pressure,
        Either::Left((Err(_), _)) => Event::PressureGone,
        Either::Right((command, _)) => Event::Input(command),
    }
}

async fn encode_loop(
    mut input: mpsc::UnboundedReceiver<Input>,
    header: FlightData,
    mut pending: Pending,
    encoding: Encoding,
    mut pressure: Option<watch::Receiver<u64>>,
) -> Result<()> {
    if encoding
        .frames
        .send(Frame::Data(header, Vec::new(), 0))
        .await
        .is_err()
    {
        return Ok(());
    }
    loop {
        let command = match next_event(&mut input, pressure.as_mut()).await {
            Event::Input(Some(command)) => command,
            Event::Input(None) => break,
            Event::PressureGone => {
                pressure = None;
                continue;
            }
            Event::Pressure => {
                if let Some(group) = pending.take()
                    && !encoding.send(group).await?
                {
                    return Ok(());
                }
                continue;
            }
        };
        let (ready, done, finish) = match command {
            Input::Batch(item) => (pending.add(item), None, false),
            Input::Flush(done) => (pending.take().into_iter().collect(), Some(done), false),
            Input::Policy(policy) => (pending.set_policy(policy), None, false),
            Input::Finish => (pending.take().into_iter().collect(), None, true),
        };
        for group in ready {
            if !encoding.send(group).await? {
                return Ok(());
            }
        }
        if let Some(done) = done {
            let _ = done.send(());
        }
        if finish {
            if encoding.reset_on_interrupt && encoding.interrupter.interrupted() {
                return Err(interrupted_error());
            }
            let _ = encoding.frames.send(Frame::End).await;
            return Ok(());
        }
    }
    Err(Error::new(ErrorKind::Closed, "topic writer dropped"))
}

struct Outgoing {
    frames: mpsc::Receiver<Frame>,
    pressure: Option<watch::Receiver<u64>>,
    held: VecDeque<Vec<Permits>>,
    ended: Arc<AtomicBool>,
    reporter: Arc<Reporter>,
}

enum Wait {
    Frame(Option<Frame>),
    Pressure,
    PressureGone,
}

impl Outgoing {
    async fn next(&mut self) -> Option<FlightData> {
        let frame = match self.frames.try_recv() {
            Ok(frame) => Some(frame),
            Err(mpsc::error::TryRecvError::Disconnected) => None,
            Err(mpsc::error::TryRecvError::Empty) => self.wait().await,
        };
        match frame {
            Some(Frame::Data(data, permits, rows)) => {
                self.reporter.record_written(rows);
                self.held.push_back(permits);
                while self.held.len() > IN_FLIGHT {
                    self.held.pop_front();
                }
                Some(data)
            }
            Some(Frame::End) => {
                self.ended.store(true, Ordering::Relaxed);
                self.held.clear();
                None
            }
            None => futures::future::pending().await,
        }
    }

    async fn wait(&mut self) -> Option<Frame> {
        loop {
            let waited = match self.pressure.as_mut() {
                Some(pressure) if !self.held.is_empty() => {
                    pressure.borrow_and_update();
                    let changed = pin!(pressure.changed());
                    let received = pin!(self.frames.recv());
                    match futures::future::select(changed, received).await {
                        Either::Left((Ok(()), _)) => Wait::Pressure,
                        Either::Left((Err(_), _)) => Wait::PressureGone,
                        Either::Right((frame, _)) => Wait::Frame(frame),
                    }
                }
                _ => Wait::Frame(self.frames.recv().await),
            };
            match waited {
                Wait::Frame(frame) => return frame,
                Wait::Pressure => self.held.clear(),
                Wait::PressureGone => self.pressure = None,
            }
        }
    }
}

async fn upload(connection: Connection, outgoing: Outgoing) -> Result<()> {
    let stream = futures::stream::unfold(outgoing, |mut outgoing| async move {
        let data = outgoing.next().await?;
        Some((data, outgoing))
    });
    let mut results = connection.do_put(stream).await?;
    while results
        .message()
        .await
        .map_err(Error::from_status)?
        .is_some()
    {}
    Ok(())
}

fn lock(failure: &Failure) -> MutexGuard<'_, Option<Error>> {
    failure.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{ArrayRef, Int64Array, new_null_array};
    use arrow_schema::{DataType, Field, FieldRef, UnionMode};

    use super::*;

    fn idle_writer(target: usize) -> (BatchWriter, mpsc::UnboundedReceiver<Input>) {
        let (input, received) = mpsc::unbounded_channel();
        let writer = BatchWriter {
            input: Some(input),
            layout: Arc::new(Layout::new(&Schema::new(vec![Field::new(
                "t",
                DataType::Int64,
                false,
            )]))),
            accepted: None,
            target_bytes: target,
            queue: Queue::new(target, Arc::new(WriteBudget::new(1 << 20))),
            unsent: VecDeque::new(),
            failure: Failure::default(),
            ended: Arc::new(AtomicBool::new(false)),
            interrupter: Interrupter::new(),
            task: None,
        };
        (writer, received)
    }

    fn rows(values: std::ops::Range<i64>) -> RecordBatch {
        let column: ArrayRef = Arc::new(Int64Array::from_iter_values(values));
        RecordBatch::try_from_iter([("t", column)]).unwrap()
    }

    fn values(input: Input) -> Vec<i64> {
        match input {
            Input::Batch(queued) => queued
                .batch
                .column(0)
                .as_primitive::<Int64Type>()
                .values()
                .to_vec(),
            _ => Vec::new(),
        }
    }

    fn queued(received: &mut mpsc::UnboundedReceiver<Input>) -> Vec<i64> {
        let mut sent = Vec::new();
        while let Ok(input) = received.try_recv() {
            sent.extend(values(input));
        }
        sent
    }

    #[tokio::test]
    async fn cancelled_enqueue_sends_rest() {
        let (mut writer, mut received) = idle_writer(80);
        let full = (QUEUE_MESSAGES * 10) as i64;
        let mut committed = false;
        let enqueue = writer.enqueue(rows(0..100), None, false, || committed = true);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), enqueue)
                .await
                .is_err()
        );
        assert!(committed);
        let mut sent = queued(&mut received);
        assert_eq!(sent, (0..full).collect::<Vec<_>>());
        let rest = tokio::spawn(async move {
            let mut rest = Vec::new();
            while let Some(input) = received.recv().await {
                rest.extend(values(input));
            }
            rest
        });
        writer.drain().await.unwrap();
        drop(writer);
        sent.extend(rest.await.unwrap());
        assert_eq!(sent, (0..100).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn cancelled_enqueue_leaves_nothing() {
        let (mut writer, mut received) = idle_writer(80);
        let full = (QUEUE_MESSAGES * 10) as i64;
        writer
            .enqueue(rows(0..full), None, false, || {})
            .await
            .unwrap();
        let mut committed = false;
        let enqueue = writer.enqueue(rows(full..full + 10), None, false, || committed = true);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), enqueue)
                .await
                .is_err()
        );
        assert!(!committed);
        assert!(writer.unsent.is_empty());
        assert_eq!(queued(&mut received), (0..full).collect::<Vec<_>>());
    }

    async fn conform(column: DataType, named: DataType, topic: DataType) -> Result<RecordBatch> {
        let values = new_null_array(&column, 1);
        let [column, named, topic] = [column, named, topic]
            .map(|data_type| Arc::new(Schema::new(vec![Field::new("pose", data_type, true)])));
        let batch = RecordBatch::try_new(column, vec![values]).unwrap();
        let (mut writer, _) = idle_writer(80);
        writer.layout = Arc::new(Layout::new(&topic));
        writer.conform(batch.with_schema(named).unwrap()).await
    }

    fn x(unit: Option<&str>) -> Field {
        let metadata = unit.map(|unit| ("unit".to_owned(), unit.to_owned()));
        Field::new("x", DataType::Float64, true).with_metadata(metadata.into_iter().collect())
    }

    #[tokio::test]
    async fn stricter_column_converted() {
        let pose = |x: Field| DataType::Struct(vec![x].into());
        let topic = pose(x(Some("m")));
        let sent = conform(
            pose(x(None).with_nullable(false)),
            pose(x(None)),
            topic.clone(),
        );
        assert_eq!(sent.await.unwrap().column(0).data_type(), &topic);
    }

    #[tokio::test]
    async fn shorter_union_refused() {
        let pose = |x: Field, fields: &[(i8, FieldRef)]| {
            let union = DataType::Union(fields.iter().cloned().collect(), UnionMode::Sparse);
            DataType::Struct(vec![x, Field::new("value", union, true)].into())
        };
        let fields = [
            (0, Arc::new(Field::new("a", DataType::Int64, true))),
            (1, Arc::new(Field::new("b", DataType::Float64, true))),
        ];
        let sent = conform(
            pose(x(None), &fields),
            pose(x(None), &fields[1..]),
            pose(x(Some("m")), &fields[1..]),
        );
        assert_eq!(sent.await.unwrap_err().kind(), ErrorKind::Schema);
    }

    fn outgoing(
        received: mpsc::Receiver<Frame>,
        pressure: Option<watch::Receiver<u64>>,
    ) -> Outgoing {
        Outgoing {
            frames: received,
            pressure,
            held: VecDeque::new(),
            ended: Arc::new(AtomicBool::new(false)),
            reporter: Arc::new(Reporter::new(
                "/t".to_owned(),
                "run/t".to_owned(),
                Connection::offline(1 << 20),
            )),
        }
    }

    #[tokio::test]
    async fn rows_counted_when_sent() {
        let (frames, received) = mpsc::channel(8);
        let mut outgoing = outgoing(received, None);
        frames
            .send(Frame::Data(FlightData::default(), Vec::new(), 3))
            .await
            .unwrap();
        assert_eq!(outgoing.reporter.written(), 0);
        outgoing.next().await.unwrap();
        assert_eq!(outgoing.reporter.written(), 3);
        frames.send(Frame::End).await.unwrap();
        assert!(outgoing.next().await.is_none());
        assert_eq!(outgoing.reporter.written(), 3);
    }

    #[tokio::test]
    async fn permits_held_two_frames() {
        let queue = Queue::new(10, Arc::new(WriteBudget::new(1000)));
        let free = || queue.semaphore.available_permits();
        let (frames, received) = mpsc::channel(8);
        let mut outgoing = outgoing(received, None);
        for _ in 0..3 {
            let permits = vec![queue.acquire(10).await.unwrap()];
            frames
                .send(Frame::Data(FlightData::default(), permits, 0))
                .await
                .unwrap();
        }
        let full = 10 * QUEUE_MESSAGES;
        assert_eq!(free(), full - 30);
        outgoing.next().await.unwrap();
        outgoing.next().await.unwrap();
        assert_eq!(free(), full - 30);
        outgoing.next().await.unwrap();
        assert_eq!(free(), full - 20);
        frames.send(Frame::End).await.unwrap();
        assert!(outgoing.next().await.is_none());
        assert_eq!(free(), full);
        assert!(outgoing.ended.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn idle_topic_frees_permits() {
        let budget = Arc::new(WriteBudget::new(10));
        let queue = Queue::new(10, budget.clone());
        let (frames, received) = mpsc::channel(8);
        let mut outgoing = outgoing(received, Some(budget.pressure()));
        let permits = vec![queue.acquire(10).await.unwrap()];
        frames
            .send(Frame::Data(FlightData::default(), permits, 0))
            .await
            .unwrap();
        outgoing.next().await.unwrap();
        let idle = tokio::spawn(async move { outgoing.next().await.is_none() });
        let other = Semaphore::new(100);
        let waiting = tokio::time::timeout(Duration::from_secs(1), budget.acquire(10, &other));
        assert!(waiting.await.is_ok_and(|permit| permit.is_some()));
        frames.send(Frame::End).await.unwrap();
        assert!(idle.await.unwrap());
    }

    #[tokio::test]
    async fn pressure_sends_pending() {
        let connection = Connection::offline(1 << 20);
        let (frames, mut sent) = mpsc::channel(8);
        let encoding = Encoding {
            encoder: Arc::new(Encoder {
                schema: rows(0..1).schema(),
                options: connection.write_options().clone(),
                compressed: false,
                limit: 1 << 20,
            }),
            frames,
            reporter: Arc::new(Reporter::new(
                "/t".to_owned(),
                "run/t".to_owned(),
                connection.clone(),
            )),
            interrupter: Interrupter::new(),
            reset_on_interrupt: false,
        };
        let pending = Pending {
            target: 1 << 20,
            policy: FlushPolicy::default(),
            queued: Vec::new(),
            bytes: 0,
            cost: 0,
            rows: 0,
            since: None,
        };
        let piece = Piece {
            batch: rows(0..3),
            bytes: 24,
            since: None,
            urgent: false,
        };
        let budget = Arc::new(WriteBudget::new(piece.cost()));
        let queue = Queue::new(1 << 20, budget.clone());
        let (input, received) = mpsc::unbounded_channel();
        let pressure = Some(budget.pressure());
        let header = FlightData::default();
        let task = tokio::spawn(encode_loop(received, header, pending, encoding, pressure));
        assert!(matches!(sent.recv().await, Some(Frame::Data(..))));
        let permit = queue.acquire(piece.cost()).await.unwrap();
        input.send(Input::Batch(piece.queued(permit))).unwrap();
        let held = tokio::time::timeout(Duration::from_millis(50), sent.recv()).await;
        assert!(held.is_err());
        let other = Semaphore::new(100);
        let waiting = tokio::spawn(async move { budget.acquire(1, &other).await.is_some() });
        let frame = tokio::time::timeout(Duration::from_secs(1), sent.recv()).await;
        let frame = frame.unwrap();
        assert!(matches!(&frame, Some(Frame::Data(_, permits, _)) if permits.len() == 1));
        drop(frame);
        assert!(waiting.await.unwrap());
        drop(input);
        let ended = task.await.unwrap().unwrap_err();
        assert_eq!(ended.kind(), ErrorKind::Closed);
    }

    #[tokio::test]
    async fn permits_kept_without_pressure() {
        let budget = Arc::new(WriteBudget::new(10));
        let queue = Queue::new(10, budget.clone());
        let (frames, received) = mpsc::channel(8);
        let mut outgoing = outgoing(received, None);
        let permits = vec![queue.acquire(10).await.unwrap()];
        frames
            .send(Frame::Data(FlightData::default(), permits, 0))
            .await
            .unwrap();
        outgoing.next().await.unwrap();
        let idle = tokio::spawn(async move { outgoing.next().await.is_none() });
        let other = Semaphore::new(100);
        let waiting = tokio::time::timeout(Duration::from_millis(100), budget.acquire(10, &other));
        assert!(waiting.await.is_err());
        frames.send(Frame::End).await.unwrap();
        assert!(idle.await.unwrap());
    }

    #[tokio::test]
    async fn item_waits_one_message() {
        let queue = Queue::new(100, Arc::new(WriteBudget::new(1000)));
        let _held = queue.acquire(99).await.unwrap();
        let large = tokio::time::timeout(Duration::from_secs(1), queue.acquire(10_000)).await;
        assert!(large.is_ok_and(|permit| permit.is_some()));
    }

    async fn draining_server(listener: tokio::net::TcpListener, pause: Duration) {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut conn = h2::server::handshake(socket).await.unwrap();
                while let Some(Ok((request, mut respond))) = conn.accept().await {
                    tokio::spawn(async move {
                        let mut body = request.into_body();
                        while let Some(Ok(chunk)) = body.data().await {
                            tokio::time::sleep(pause).await;
                            let _ = body.flow_control().release_capacity(chunk.len());
                        }
                        let response = http::Response::builder()
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let mut send = respond.send_response(response, false).unwrap();
                        let mut trailers = http::HeaderMap::new();
                        trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
                        let _ = send.send_trailers(trailers);
                    });
                }
            });
        }
    }

    async fn recording_server(
        listener: tokio::net::TcpListener,
        outcomes: mpsc::UnboundedSender<&'static str>,
    ) {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let outcomes = outcomes.clone();
            tokio::spawn(async move {
                let mut conn = h2::server::handshake(socket).await.unwrap();
                while let Some(Ok((request, mut respond))) = conn.accept().await {
                    let outcomes = outcomes.clone();
                    tokio::spawn(async move {
                        let mut body = request.into_body();
                        let outcome = loop {
                            match body.data().await {
                                Some(Ok(chunk)) => {
                                    let _ = body.flow_control().release_capacity(chunk.len());
                                }
                                Some(Err(_)) => break "reset",
                                None => break "ended",
                            }
                        };
                        let _ = outcomes.send(outcome);
                        if outcome == "ended" {
                            let response = http::Response::builder()
                                .header("content-type", "application/grpc")
                                .body(())
                                .unwrap();
                            let mut send = respond.send_response(response, false).unwrap();
                            let mut trailers = http::HeaderMap::new();
                            trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
                            let _ = send.send_trailers(trailers);
                        }
                    });
                }
            });
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn interrupted_end_per_policy() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (outcomes, mut recorded) = mpsc::unbounded_channel();
        tokio::spawn(recording_server(listener, outcomes));
        let connection = Connection::offline_at(1 << 20, port);
        for (reset, expected) in [(true, "reset"), (false, "ended")] {
            let reporter = Arc::new(Reporter::new(
                "/t".to_owned(),
                "run/t".to_owned(),
                connection.clone(),
            ));
            let schema = Arc::new(Schema::new(vec![Field::new(
                "timestamp_ns",
                DataType::Int64,
                false,
            )]));
            let interrupter = Interrupter::new();
            let mut writer = BatchWriter::open(
                &connection,
                reporter,
                String::new(),
                &schema,
                connection.scope().token(),
                interrupter.clone(),
                reset,
            );
            let column: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
            let batch = RecordBatch::try_from_iter([("timestamp_ns", column)]).unwrap();
            writer.enqueue(batch, None, false, || {}).await.unwrap();
            writer.flush().await.unwrap();
            interrupter.interrupt();
            let finished = tokio::time::timeout(Duration::from_secs(5), writer.finish())
                .await
                .unwrap();
            assert_eq!(
                finished.unwrap_err().to_string(),
                interrupted_error().to_string()
            );
            let outcome = tokio::time::timeout(Duration::from_secs(5), recorded.recv())
                .await
                .unwrap();
            assert_eq!(outcome, Some(expected), "reset_on_interrupt {reset}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn tiny_batches_no_hang() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(draining_server(listener, Duration::ZERO));
        let connection = Connection::offline_at(1 << 20, port);
        let reporter = Arc::new(Reporter::new(
            "/t".to_owned(),
            "run/t".to_owned(),
            connection.clone(),
        ));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "timestamp_ns",
            DataType::Int64,
            false,
        )]));
        let mut writer = BatchWriter::open(
            &connection,
            reporter,
            String::new(),
            &schema,
            connection.scope().token(),
            Interrupter::new(),
            false,
        );
        for i in 0..12_000 {
            let column: ArrayRef = Arc::new(Int64Array::from(vec![i]));
            let batch = RecordBatch::try_from_iter([("timestamp_ns", column)]).unwrap();
            let pushed = tokio::time::timeout(
                Duration::from_secs(5),
                writer.enqueue(batch, None, false, || {}),
            )
            .await;
            assert!(matches!(pushed, Ok(Ok(()))), "push {i} stuck");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn small_messages_slow_server() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(draining_server(listener, Duration::from_millis(5)));
        let connection = Connection::offline_at(1 << 20, port);
        let schema = rows(0..1).schema();
        let uploads = (0..8).map(|_| {
            let reporter = Arc::new(Reporter::new(
                "/t".to_owned(),
                "run/t".to_owned(),
                connection.clone(),
            ));
            let mut writer = BatchWriter::open(
                &connection,
                reporter,
                String::new(),
                &schema,
                connection.scope().token(),
                Interrupter::new(),
                false,
            );
            async move {
                writer.set_policy(FlushPolicy::default().max_rows(1))?;
                for i in 0..60 {
                    writer.enqueue(rows(i..i + 1), None, false, || {}).await?;
                }
                writer.finish().await
            }
        });
        let uploads = futures::future::try_join_all(uploads);
        tokio::time::timeout(Duration::from_secs(20), uploads)
            .await
            .expect("an upload hung")
            .unwrap();
    }

    async fn refused_writer(after: usize) -> (BatchWriter, Arc<crate::mock::Mock>) {
        let (connection, mock) = crate::mock::serve_uploads(|_, _| unreachable!()).await;
        mock.refuse(1, after);
        let reporter = Arc::new(Reporter::new(
            "/t".to_owned(),
            "run/t".to_owned(),
            connection.clone(),
        ));
        let writer = BatchWriter::open(
            &connection,
            reporter,
            String::new(),
            &rows(0..1).schema(),
            connection.scope().token(),
            Interrupter::new(),
            false,
        );
        (writer, mock)
    }

    async fn upload(mut writer: BatchWriter, batches: &[RecordBatch]) -> Result<()> {
        let upload = async {
            for batch in batches {
                writer.enqueue(batch.clone(), None, false, || {}).await?;
            }
            writer.finish().await
        };
        tokio::time::timeout(Duration::from_secs(5), upload)
            .await
            .expect("the upload hung")
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn refused_upload_resent() {
        let (writer, mock) = refused_writer(0).await;
        for _ in 0..200 {
            if mock.refused() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(mock.refused(), 1);
        upload(writer, &[rows(0..3), rows(3..5)]).await.unwrap();
        assert_eq!(mock.rows(), 5);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn refused_empty_upload_resent() {
        let (writer, mock) = refused_writer(0).await;
        upload(writer, &[]).await.unwrap();
        assert_eq!(mock.refused(), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cut_rows_not_resent() {
        let (writer, mock) = refused_writer(16 << 10).await;
        let error = upload(writer, &[rows(0..4096)]).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Connection);
        assert_eq!(mock.refused(), 1);
        assert_eq!(mock.rows(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn written_after_finish() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(draining_server(listener, Duration::ZERO));
        let connection = Connection::offline_at(1 << 20, port);
        let reporter = Arc::new(Reporter::new(
            "/t".to_owned(),
            "run/t".to_owned(),
            connection.clone(),
        ));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "timestamp_ns",
            DataType::Int64,
            false,
        )]));
        let mut writer = BatchWriter::open(
            &connection,
            reporter.clone(),
            String::new(),
            &schema,
            connection.scope().token(),
            Interrupter::new(),
            false,
        );
        for values in [vec![1, 2, 3], vec![4, 5]] {
            let column: ArrayRef = Arc::new(Int64Array::from(values));
            let batch = RecordBatch::try_from_iter([("timestamp_ns", column)]).unwrap();
            writer.enqueue(batch, None, false, || {}).await.unwrap();
        }
        let finished = tokio::time::timeout(Duration::from_secs(5), writer.finish())
            .await
            .unwrap();
        assert!(finished.is_ok(), "{finished:?}");
        assert_eq!(reporter.written(), 5);
    }

    #[test]
    fn tiny_piece_cost() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("timestamp_ns", DataType::Int64, false),
            Field::new("value", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(arrow_array::Float64Array::from(vec![1.0])),
            ],
        )
        .unwrap();
        let piece = Piece {
            bytes: estimate(&batch),
            batch,
            since: None,
            urgent: false,
        };
        assert_eq!(piece.cost(), 16 + PIECE_COST + 2 * COLUMN_COST);
    }
}
