use std::marker::PhantomData;
use std::sync::Arc;

use arrow_array::builder::{FixedSizeListBuilder, ListBuilder, PrimitiveBuilder};
use arrow_array::{ArrayRef, ArrowPrimitiveType, ListArray, StructArray};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer};
use arrow_schema::{DataType, Field, Fields};

pub trait StructBuilder<T>: Default + Send + 'static {
    fn fields() -> Fields;
    fn append(&mut self, value: Option<&T>);
    fn finish(&mut self) -> Vec<ArrayRef>;
}

pub fn struct_field<T, B: StructBuilder<T>>(name: &str, nullable: bool) -> Field {
    Field::new(name, DataType::Struct(B::fields()), nullable)
}

pub struct Nested<T, B> {
    builder: B,
    valid: NullBufferBuilder,
    value: PhantomData<fn(&T)>,
}

impl<T, B: StructBuilder<T>> Default for Nested<T, B> {
    fn default() -> Self {
        Self {
            builder: B::default(),
            valid: NullBufferBuilder::new(0),
            value: PhantomData,
        }
    }
}

impl<T, B: StructBuilder<T>> Nested<T, B> {
    pub fn append(&mut self, value: Option<&T>) {
        self.valid.append(value.is_some());
        self.builder.append(value);
    }

    pub fn finish(&mut self) -> ArrayRef {
        let columns = self.builder.finish();
        let nulls = self.valid.finish();
        Arc::new(StructArray::new(B::fields(), columns, nulls))
    }
}

pub fn list_field(name: &str, item: DataType, nullable: bool) -> Field {
    let item = Arc::new(Field::new_list_field(item, true));
    Field::new(name, DataType::List(item), nullable)
}

pub fn fixed_list_field(name: &str, item: DataType, size: i32) -> Field {
    let item = Arc::new(Field::new_list_field(item, true));
    Field::new(name, DataType::FixedSizeList(item, size), false)
}

pub fn append_list<T: ArrowPrimitiveType>(
    builder: &mut ListBuilder<PrimitiveBuilder<T>>,
    values: Option<&[T::Native]>,
) {
    match values {
        Some(values) => {
            builder.values().append_slice(values);
            builder.append(true);
        }
        None => builder.append(false),
    }
}

pub fn append_fixed_list<T: ArrowPrimitiveType>(
    builder: &mut FixedSizeListBuilder<PrimitiveBuilder<T>>,
    values: &[T::Native],
) {
    builder.values().append_slice(values);
    builder.append(true);
}

pub fn struct_list_field<T, B: StructBuilder<T>>(name: &str, nullable: bool) -> Field {
    let item = Field::new_list_field(DataType::Struct(B::fields()), true);
    Field::new(name, DataType::List(Arc::new(item)), nullable)
}

pub struct StructList<T, B> {
    offsets: Vec<i32>,
    items: Nested<T, B>,
}

impl<T, B: StructBuilder<T>> Default for StructList<T, B> {
    fn default() -> Self {
        Self {
            offsets: vec![0],
            items: Nested::default(),
        }
    }
}

impl<T, B: StructBuilder<T>> StructList<T, B> {
    pub fn append(&mut self, values: &[T]) {
        for value in values {
            self.items.append(Some(value));
        }
        let last = self.offsets.last().copied().unwrap_or(0);
        self.offsets.push(last + values.len() as i32);
    }

    pub fn finish(&mut self) -> ArrayRef {
        let offsets = std::mem::replace(&mut self.offsets, vec![0]);
        let item = Field::new_list_field(DataType::Struct(B::fields()), true);
        Arc::new(ListArray::new(
            Arc::new(item),
            OffsetBuffer::new(offsets.into()),
            self.items.finish(),
            None,
        ))
    }
}
