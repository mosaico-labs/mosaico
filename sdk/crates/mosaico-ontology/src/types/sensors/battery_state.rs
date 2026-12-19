use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, Float32Builder, ListBuilder, StringBuilder, UInt8Builder,
};
use arrow_array::types::{Float32Type, UInt8Type};
use arrow_array::{ArrayRef, RecordBatch, StructArray};
use arrow_schema::{DataType, Field, Fields};
use mosaico_core::build::{append_list, list_field};
use mosaico_core::columns::{
    Optional, OptionalList, OptionalStruct, Required, RequiredBool, RequiredString,
};
use mosaico_core::{Decode, Encode, Ontology, RecordBuilder, Result};

use crate::types::data::header::{
    Header, HeaderColumns, HeaderView, OptionalHeader, check_header, header_field, header_size,
};

/// The state of a battery power supply, modeled after ROS `sensor_msgs/msg/BatteryState`.
///
/// Measurements that a battery may not report are optional. Reads give a
/// [`BatteryStateView`] of each row. It matches the `BatteryState` Python class of the ROS
/// bridge, and its topics have the ontology tag `BatteryState`.
#[derive(Debug, Clone, PartialEq)]
pub struct BatteryState {
    /// Optional metadata of the measurement: timestamp, reference frame and sample counter.
    pub header: Option<Header>,
    /// The battery voltage, in V.
    pub voltage: f32,
    /// The battery temperature, in °C, if reported.
    pub temperature: Option<f32>,
    /// The current, in A, if reported; negative while discharging, as in ROS.
    pub current: Option<f32>,
    /// The charge, in Ah, if reported.
    pub charge: Option<f32>,
    /// The capacity when last full, in Ah, if reported.
    pub capacity: Option<f32>,
    /// The capacity the battery was designed for, in Ah, if reported.
    pub design_capacity: Option<f32>,
    /// The state of charge. ROS gives it from 0 to 1; the scale is not checked.
    pub percentage: f32,
    /// The charging status, as a `POWER_SUPPLY_STATUS_*` code of ROS (0 means unknown).
    pub power_supply_status: u8,
    /// The battery health, as a `POWER_SUPPLY_HEALTH_*` code of ROS (0 means unknown).
    pub power_supply_health: u8,
    /// The battery chemistry, as a `POWER_SUPPLY_TECHNOLOGY_*` code of ROS (0 means unknown).
    pub power_supply_technology: u8,
    /// Whether the battery is present.
    pub present: bool,
    /// Where the battery is, such as the name of its slot.
    pub location: String,
    /// The serial number of the battery.
    pub serial_number: String,
    /// The voltage of each cell, in V, if reported.
    pub cell_voltage: Option<Vec<f32>>,
    /// The temperature of each cell, in °C, if reported.
    pub cell_temperature: Option<Vec<f32>>,
}

pub struct BatteryStateColumns {
    header: OptionalStruct<HeaderColumns>,
    voltage: Required<Float32Type>,
    temperature: Optional<Float32Type>,
    current: Optional<Float32Type>,
    charge: Optional<Float32Type>,
    capacity: Optional<Float32Type>,
    design_capacity: Optional<Float32Type>,
    percentage: Required<Float32Type>,
    power_supply_status: Required<UInt8Type>,
    power_supply_health: Required<UInt8Type>,
    power_supply_technology: Required<UInt8Type>,
    present: RequiredBool,
    location: RequiredString,
    serial_number: RequiredString,
    cell_voltage: OptionalList<Float32Type>,
    cell_temperature: OptionalList<Float32Type>,
}

/// A view of one [`BatteryState`] row of an Arrow record batch, read in place without
/// copying.
///
/// Data streamers give one per message, such as the `data` of each
/// [`mosaico_core::Message`] of a [`mosaico_core::TopicDataStreamer`].
/// [`to_model`](Self::to_model) copies the row into an owned [`BatteryState`].
///
/// The names and types of the columns are checked once per batch, before any view is made.
/// The accessors that return [`Result`] then fail only on the values of this row, with
/// [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema): when a required field is null,
/// or when a list of cell values holds a null item. An optional field gives `None` when it
/// is null or the batch has no such column.
#[derive(Clone, Copy)]
pub struct BatteryStateView<'a> {
    columns: &'a BatteryStateColumns,
    row: usize,
}

impl<'a> BatteryStateView<'a> {
    /// Returns the header, or `None` if the row has none.
    #[must_use]
    pub fn header(&self) -> Option<HeaderView<'a>> {
        let columns = self.columns.header.get(self.row)?;
        Some(HeaderView::new(columns, self.row))
    }

    /// Returns the battery voltage, in V.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the voltage is null in
    /// this row.
    pub fn voltage(&self) -> Result<f32> {
        self.columns.voltage.get(self.row)
    }

    /// Returns the battery temperature, in °C, if reported.
    #[must_use]
    pub fn temperature(&self) -> Option<f32> {
        self.columns.temperature.get(self.row)
    }

    /// Returns the current, in A, if reported.
    #[must_use]
    pub fn current(&self) -> Option<f32> {
        self.columns.current.get(self.row)
    }

    /// Returns the charge, in Ah, if reported.
    #[must_use]
    pub fn charge(&self) -> Option<f32> {
        self.columns.charge.get(self.row)
    }

    /// Returns the capacity when last full, in Ah, if reported.
    #[must_use]
    pub fn capacity(&self) -> Option<f32> {
        self.columns.capacity.get(self.row)
    }

    /// Returns the capacity the battery was designed for, in Ah, if reported.
    #[must_use]
    pub fn design_capacity(&self) -> Option<f32> {
        self.columns.design_capacity.get(self.row)
    }

    /// Returns the state of charge.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the state of charge is
    /// null in this row.
    pub fn percentage(&self) -> Result<f32> {
        self.columns.percentage.get(self.row)
    }

    /// Returns the charging status code.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the charging status is
    /// null in this row.
    pub fn power_supply_status(&self) -> Result<u8> {
        self.columns.power_supply_status.get(self.row)
    }

    /// Returns the battery health code.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the health code is null
    /// in this row.
    pub fn power_supply_health(&self) -> Result<u8> {
        self.columns.power_supply_health.get(self.row)
    }

    /// Returns the battery chemistry code.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the chemistry code is
    /// null in this row.
    pub fn power_supply_technology(&self) -> Result<u8> {
        self.columns.power_supply_technology.get(self.row)
    }

    /// Returns whether the battery is present.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the presence is null in
    /// this row.
    pub fn present(&self) -> Result<bool> {
        self.columns.present.get(self.row)
    }

    /// Returns where the battery is, such as the name of its slot.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the location is null in
    /// this row.
    pub fn location(&self) -> Result<&'a str> {
        self.columns.location.get(self.row)
    }

    /// Returns the serial number of the battery.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the serial number is
    /// null in this row.
    pub fn serial_number(&self) -> Result<&'a str> {
        self.columns.serial_number.get(self.row)
    }

    /// Returns the voltage of each cell, in V, if reported.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the list of cell
    /// voltages holds a null item.
    pub fn cell_voltage(&self) -> Result<Option<&'a [f32]>> {
        self.columns.cell_voltage.get(self.row)
    }

    /// Returns the temperature of each cell, in °C, if reported.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the list of cell
    /// temperatures holds a null item.
    pub fn cell_temperature(&self) -> Result<Option<&'a [f32]>> {
        self.columns.cell_temperature.get(self.row)
    }

    /// Copies the row into an owned [`BatteryState`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if a required value is
    /// null in this row or a list holds a null item.
    pub fn to_model(&self) -> Result<BatteryState> {
        Ok(BatteryState {
            header: self.header().map(|h| h.to_model()).transpose()?,
            voltage: self.voltage()?,
            temperature: self.temperature(),
            current: self.current(),
            charge: self.charge(),
            capacity: self.capacity(),
            design_capacity: self.design_capacity(),
            percentage: self.percentage()?,
            power_supply_status: self.power_supply_status()?,
            power_supply_health: self.power_supply_health()?,
            power_supply_technology: self.power_supply_technology()?,
            present: self.present()?,
            location: self.location()?.to_owned(),
            serial_number: self.serial_number()?.to_owned(),
            cell_voltage: self.cell_voltage()?.map(<[f32]>::to_vec),
            cell_temperature: self.cell_temperature()?.map(<[f32]>::to_vec),
        })
    }
}

impl Ontology for BatteryState {
    const TAG: &'static str = "BatteryState";
}

impl Decode for BatteryState {
    type Columns = BatteryStateColumns;
    type View<'a> = BatteryStateView<'a>;

    fn columns(batch: &RecordBatch) -> Result<BatteryStateColumns> {
        let array = StructArray::from(batch.clone());
        let a = &array;
        Ok(BatteryStateColumns {
            header: OptionalStruct::new(a, "", "header", HeaderColumns::new)?,
            voltage: Required::new(a, "", "voltage")?,
            temperature: Optional::new(a, "", "temperature")?,
            current: Optional::new(a, "", "current")?,
            charge: Optional::new(a, "", "charge")?,
            capacity: Optional::new(a, "", "capacity")?,
            design_capacity: Optional::new(a, "", "design_capacity")?,
            percentage: Required::new(a, "", "percentage")?,
            power_supply_status: Required::new(a, "", "power_supply_status")?,
            power_supply_health: Required::new(a, "", "power_supply_health")?,
            power_supply_technology: Required::new(a, "", "power_supply_technology")?,
            present: RequiredBool::new(a, "", "present")?,
            location: RequiredString::new(a, "", "location")?,
            serial_number: RequiredString::new(a, "", "serial_number")?,
            cell_voltage: OptionalList::new(a, "", "cell_voltage")?,
            cell_temperature: OptionalList::new(a, "", "cell_temperature")?,
        })
    }

    fn view(columns: &BatteryStateColumns, row: usize) -> BatteryStateView<'_> {
        BatteryStateView { columns, row }
    }

    fn from_view(view: &BatteryStateView<'_>) -> Result<BatteryState> {
        view.to_model()
    }
}

/// Collects [`BatteryState`] values into the Arrow columns of a record batch.
///
/// It is the [`RecordBuilder`] of [`BatteryState`]: a
/// [`TopicDataWriter`](mosaico_core::TopicDataWriter) uses it to turn pushed values into record
/// batches, so most code never needs it. [`append`](RecordBuilder::append) adds one value, and
/// [`finish`](RecordBuilder::finish) returns the name and the column of each field of
/// [`Encode::fields`], and leaves the builder empty. The builder does not check the values:
/// call [`Encode::check`] first, as
/// [`TopicDataWriter::push`](mosaico_core::TopicDataWriter::push) does.
#[derive(Default)]
pub struct BatteryStateBuilder {
    header: OptionalHeader,
    voltage: Float32Builder,
    temperature: Float32Builder,
    current: Float32Builder,
    charge: Float32Builder,
    capacity: Float32Builder,
    design_capacity: Float32Builder,
    percentage: Float32Builder,
    power_supply_status: UInt8Builder,
    power_supply_health: UInt8Builder,
    power_supply_technology: UInt8Builder,
    present: BooleanBuilder,
    location: StringBuilder,
    serial_number: StringBuilder,
    cell_voltage: ListBuilder<Float32Builder>,
    cell_temperature: ListBuilder<Float32Builder>,
}

impl RecordBuilder<BatteryState> for BatteryStateBuilder {
    fn append(&mut self, value: &BatteryState) {
        self.header.append(value.header.as_ref());
        self.voltage.append_value(value.voltage);
        self.temperature.append_option(value.temperature);
        self.current.append_option(value.current);
        self.charge.append_option(value.charge);
        self.capacity.append_option(value.capacity);
        self.design_capacity.append_option(value.design_capacity);
        self.percentage.append_value(value.percentage);
        self.power_supply_status
            .append_value(value.power_supply_status);
        self.power_supply_health
            .append_value(value.power_supply_health);
        self.power_supply_technology
            .append_value(value.power_supply_technology);
        self.present.append_value(value.present);
        self.location.append_value(&value.location);
        self.serial_number.append_value(&value.serial_number);
        append_list(&mut self.cell_voltage, value.cell_voltage.as_deref());
        append_list(
            &mut self.cell_temperature,
            value.cell_temperature.as_deref(),
        );
    }

    fn finish(&mut self) -> Vec<(&'static str, ArrayRef)> {
        vec![
            ("header", self.header.finish()),
            ("voltage", Arc::new(self.voltage.finish())),
            ("temperature", Arc::new(self.temperature.finish())),
            ("current", Arc::new(self.current.finish())),
            ("charge", Arc::new(self.charge.finish())),
            ("capacity", Arc::new(self.capacity.finish())),
            ("design_capacity", Arc::new(self.design_capacity.finish())),
            ("percentage", Arc::new(self.percentage.finish())),
            (
                "power_supply_status",
                Arc::new(self.power_supply_status.finish()),
            ),
            (
                "power_supply_health",
                Arc::new(self.power_supply_health.finish()),
            ),
            (
                "power_supply_technology",
                Arc::new(self.power_supply_technology.finish()),
            ),
            ("present", Arc::new(self.present.finish())),
            ("location", Arc::new(self.location.finish())),
            ("serial_number", Arc::new(self.serial_number.finish())),
            ("cell_voltage", Arc::new(self.cell_voltage.finish())),
            ("cell_temperature", Arc::new(self.cell_temperature.finish())),
        ]
    }
}

impl Encode for BatteryState {
    type Builder = BatteryStateBuilder;

    fn fields() -> Fields {
        let f32_field = |name, nullable| Field::new(name, DataType::Float32, nullable);
        let u8_field = |name| Field::new(name, DataType::UInt8, false);
        Fields::from(vec![
            header_field(),
            f32_field("voltage", false),
            f32_field("temperature", true),
            f32_field("current", true),
            f32_field("charge", true),
            f32_field("capacity", true),
            f32_field("design_capacity", true),
            f32_field("percentage", false),
            u8_field("power_supply_status"),
            u8_field("power_supply_health"),
            u8_field("power_supply_technology"),
            Field::new("present", DataType::Boolean, false),
            Field::new("location", DataType::Utf8, false),
            Field::new("serial_number", DataType::Utf8, false),
            list_field("cell_voltage", DataType::Float32, true),
            list_field("cell_temperature", DataType::Float32, true),
        ])
    }

    fn size(&self) -> usize {
        let list = |values: &Option<Vec<f32>>| values.as_ref().map_or(0, |v| 4 * v.len());
        header_size(self.header.as_ref())
            + 48
            + self.location.len()
            + self.serial_number.len()
            + list(&self.cell_voltage)
            + list(&self.cell_temperature)
    }

    fn check(&self) -> Result<()> {
        check_header(self.header.as_ref())
    }
}
