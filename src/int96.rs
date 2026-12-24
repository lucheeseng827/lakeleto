//! Timestamps of Parquet's old 96-bit type, `INT96`, which Spark, Hive and Impala write: a day, and
//! the nanoseconds since its midnight.
//!
//! The `parquet` crate reads them as nanoseconds since 1970 unless told otherwise, and those reach
//! from 1677 to 2262: a date outside of that comes out as another one, with nothing said, and
//! `9999-12-31` is a common one for "no end". Here they are read as microseconds, which hold every
//! date they can be of in practice; the digits below a microsecond are left out. A file whose
//! writer left its Arrow schema in it, with another unit or a time zone for the column, is read as
//! that says.
//!
//! Every reader of plain Parquet files goes through [`reader`] or [`settled`], and so does Delta's.
//! DataFusion's own reader is told the same in a session's options (`coerce_int96`), and Iceberg's
//! goes by the table's schema ([`crate::iceberg`]).

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{TimestampMicrosecondType, TimestampNanosecondType};
use arrow_array::{
    ArrayRef, FixedSizeListArray, LargeListArray, LargeListViewArray, ListArray, ListViewArray,
    MapArray, StructArray,
};
use arrow_schema::{
    DataType, Field, FieldRef, Fields, Schema as ArrowSchema, TimeUnit, UnionFields, UnionMode,
};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::basic::Type;
use parquet::file::reader::ChunkReader;

use crate::error::{EngineError, Result};

const MICROS: DataType = DataType::Timestamp(TimeUnit::Microsecond, None);
const NANOS: DataType = DataType::Timestamp(TimeUnit::Nanosecond, None);

/// What an old timestamp is among the types of a file's columns ([`columns`]) until it is known
/// what it is beside: a type that a Parquet file has no column of.
fn old() -> DataType {
    DataType::Union(UnionFields::empty(), UnionMode::Sparse)
}

/// Where in a column a value is: in the struct's field of a name, and in none for a list's or map's.
type Place = Vec<Option<String>>;

/// `ty` with every type in it that has values of its own as `leaf` gives it, one after another as
/// a file has its columns.
fn mapped(ty: &DataType, leaf: &mut dyn FnMut(&Place, &DataType) -> DataType) -> DataType {
    fn each(
        ty: &DataType,
        place: &mut Place,
        leaf: &mut dyn FnMut(&Place, &DataType) -> DataType,
    ) -> DataType {
        use DataType::*;
        let mut inside = |name: Option<&str>, field: &FieldRef| -> FieldRef {
            place.push(name.map(str::to_string));
            let ty = each(field.data_type(), place, leaf);
            place.pop();
            Arc::new(field.as_ref().clone().with_data_type(ty))
        };
        match ty {
            Struct(fields) => {
                let fields = fields.iter().map(|field| inside(Some(field.name()), field));
                Struct(fields.collect())
            }
            List(field) => List(inside(None, field)),
            LargeList(field) => LargeList(inside(None, field)),
            FixedSizeList(field, n) => FixedSizeList(inside(None, field), *n),
            ListView(field) => ListView(inside(None, field)),
            LargeListView(field) => LargeListView(inside(None, field)),
            Map(field, sorted) => Map(inside(None, field), *sorted),
            ty => leaf(place, ty),
        }
    }
    each(ty, &mut Vec::new(), leaf)
}

/// The types that [`mapped`] gives, by where they are.
fn places(ty: &DataType) -> Vec<(Place, DataType)> {
    let mut all = Vec::new();
    mapped(ty, &mut |place, leaf| {
        all.push((place.clone(), leaf.clone()));
        DataType::Null
    });
    all
}

/// Whether a value in a column of the type `ty` is of the type `leaf`.
pub(crate) fn has(ty: &DataType, leaf: &DataType) -> bool {
    places(ty).iter().any(|(_, ty)| ty == leaf)
}

/// The columns of the file with this footer, their old timestamps marked for [`agreed`].
pub(crate) fn columns(footer: &ArrowReaderMetadata) -> Fields {
    let fields = footer.schema().fields();
    let columns = footer.parquet_schema().columns();
    let mut physical = columns.iter().map(|c| c.physical_type());
    if !physical.clone().any(|ty| ty == Type::INT96) {
        return fields.clone();
    }
    let mut leaf = |_: &Place, ty: &DataType| match physical.next() {
        Some(Type::INT96) if *ty == NANOS => old(),
        _ => ty.clone(),
    };
    let each = fields.iter().map(|field| {
        let ty = mapped(field.data_type(), &mut leaf);
        Arc::new(field.as_ref().clone().with_data_type(ty))
    });
    each.collect()
}

/// What a column that has these types ([`columns`]) in the files of one table is read as from each.
///
/// Where some have an old timestamp and all the others one and the same in microseconds or
/// nanoseconds, it is in microseconds, and an instant if the others' is, as Spark's are. Every other
/// type is left as it is, and files of two are not of one table ([`agreed`]).
pub(crate) fn together(kinds: &[DataType]) -> Vec<DataType> {
    let mark = old();
    if !kinds.iter().any(|kind| has(kind, &mark)) {
        return kinds.to_vec();
    }
    // Whether an old one is there, and which others are.
    let mut seen: HashMap<Place, (bool, Vec<DataType>)> = HashMap::new();
    for (place, ty) in kinds.iter().flat_map(places) {
        let (old, others) = seen.entry(place).or_default();
        if ty == mark {
            *old = true;
        } else if ty != DataType::Null && !others.contains(&ty) {
            others.push(ty);
        }
    }
    let table = |place: &Place| match &seen[place] {
        (false, _) => None,
        (true, others) => match others.as_slice() {
            [] => Some(MICROS),
            [DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, zone)]
                if matches!(zone.as_deref(), None | Some("UTC")) =>
            {
                Some(DataType::Timestamp(TimeUnit::Microsecond, zone.clone()))
            }
            _ => None,
        },
    };
    let read = |kind| {
        mapped(kind, &mut |place, ty| match table(place) {
            Some(table) if *ty != DataType::Null => table,
            _ if *ty == mark => MICROS,
            _ => ty.clone(),
        })
    };
    kinds.iter().map(read).collect()
}

/// What a file that has a column of the type `kind` ([`columns`]) reads it as by itself.
pub(crate) fn alone(kind: &DataType) -> DataType {
    let mark = old();
    mapped(kind, &mut |_, ty| match ty {
        ty if *ty == mark => MICROS,
        ty => ty.clone(),
    })
}

/// The one type that a column with these ([`columns`]) in its files is read as ([`together`]), or
/// two of them, as each file by itself has it, that are not of one table: the last such, and the
/// first that it is not read as one with.
pub(crate) fn agreed(kinds: &[DataType]) -> std::result::Result<DataType, [DataType; 2]> {
    let mut read = together(kinds);
    if read.windows(2).all(|two| two[0] == two[1]) {
        return Ok(read.swap_remove(0));
    }
    let apart = |one: &DataType, other: &DataType| {
        let two = together(&[one.clone(), other.clone()]);
        two[0] != two[1]
    };
    let two = kinds.iter().rev().find_map(|last| {
        let other = kinds.iter().find(|kind| apart(kind, last))?;
        Some([alone(other), alone(last)])
    });
    Err(two.unwrap_or_else(|| [alone(&kinds[0]), alone(&kinds[kinds.len() - 1])]))
}

/// `footer`, by which a file is read, with its old timestamps in microseconds; in a folder read as
/// `table`, as that has them.
pub(crate) fn settled(
    footer: ArrowReaderMetadata,
    table: Option<&ArrowSchema>,
) -> Result<ArrowReaderMetadata> {
    let columns = columns(&footer);
    if columns == *footer.schema().fields() {
        return Ok(footer);
    }
    let mark = old();
    let each = columns.iter().map(|field| -> Field {
        let field = field.as_ref().clone();
        if !has(field.data_type(), &mark) {
            return field;
        }
        let table = table.and_then(|table| table.field_with_name(field.name()).ok());
        let table: HashMap<Place, DataType> = table
            .map_or_else(Vec::new, |field| places(field.data_type()))
            .into_iter()
            .collect();
        let ty = mapped(field.data_type(), &mut |place, ty| match table.get(place) {
            _ if *ty != mark => ty.clone(),
            Some(ty @ DataType::Timestamp(TimeUnit::Microsecond, _)) => ty.clone(),
            _ => MICROS,
        });
        field.with_data_type(ty)
    });
    let fields: Vec<Field> = each.collect();
    let schema = ArrowSchema::new_with_metadata(fields, footer.schema().metadata().clone());
    let options = ArrowReaderOptions::new().with_schema(Arc::new(schema));
    ArrowReaderMetadata::try_new(footer.metadata().clone(), options).map_err(EngineError::parquet)
}

/// A reader of the Parquet file `file`, its footer read and its rows not yet: [`settled`].
pub(crate) fn reader<T: ChunkReader + 'static>(
    file: T,
    table: Option<&ArrowSchema>,
) -> Result<ParquetRecordBatchReaderBuilder<T>> {
    let footer = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new());
    let footer = settled(footer.map_err(EngineError::parquet)?, table)?;
    Ok(ParquetRecordBatchReaderBuilder::new_with_metadata(
        file, footer,
    ))
}

/// The type `ty` of a column in a file, its nanoseconds in microseconds where `table`, the type the
/// column has in the table, has those: beside old timestamps in other files ([`together`]).
pub(crate) fn in_micros(ty: &DataType, table: &DataType) -> DataType {
    if ty == table || !places(ty).iter().any(|(_, ty)| is_nanos(ty)) {
        return ty.clone();
    }
    let table: HashMap<Place, DataType> = places(table).into_iter().collect();
    mapped(ty, &mut |place, ty| match (ty, table.get(place)) {
        (
            DataType::Timestamp(TimeUnit::Nanosecond, zone),
            Some(DataType::Timestamp(TimeUnit::Microsecond, _)),
        ) => DataType::Timestamp(TimeUnit::Microsecond, zone.clone()),
        _ => ty.clone(),
    })
}

fn is_nanos(ty: &DataType) -> bool {
    matches!(ty, DataType::Timestamp(TimeUnit::Nanosecond, _))
}

/// `column` as `ty`, the type that [`in_micros`] gives its own. The digits below a microsecond are
/// left out as they are of an old timestamp, also before 1970: arrow's cast rounds those up, to
/// another microsecond than the same time has in another file.
pub(crate) fn floored(column: &ArrayRef, ty: &DataType) -> ArrayRef {
    use DataType::*;
    if column.data_type() == ty {
        return column.clone();
    }
    let nulls = column.nulls().cloned();
    match ty {
        Timestamp(TimeUnit::Microsecond, zone) if is_nanos(column.data_type()) => {
            let nanos = column.as_primitive::<TimestampNanosecondType>();
            let micros = nanos.unary::<_, TimestampMicrosecondType>(|n| n.div_euclid(1_000));
            Arc::new(micros.with_timezone_opt(zone.clone()))
        }
        Struct(fields) => {
            let columns = column.as_struct().columns().iter().zip(fields);
            let columns = columns.map(|(c, field)| floored(c, field.data_type()));
            Arc::new(StructArray::new(fields.clone(), columns.collect(), nulls))
        }
        List(field) => {
            let list = column.as_list::<i32>();
            let values = floored(list.values(), field.data_type());
            let offsets = list.offsets().clone();
            Arc::new(ListArray::new(field.clone(), offsets, values, nulls))
        }
        LargeList(field) => {
            let list = column.as_list::<i64>();
            let values = floored(list.values(), field.data_type());
            let offsets = list.offsets().clone();
            Arc::new(LargeListArray::new(field.clone(), offsets, values, nulls))
        }
        FixedSizeList(field, n) => {
            let values = floored(column.as_fixed_size_list().values(), field.data_type());
            Arc::new(FixedSizeListArray::new(field.clone(), *n, values, nulls))
        }
        ListView(field) => {
            let list = column.as_list_view::<i32>();
            let values = floored(list.values(), field.data_type());
            let (offsets, sizes) = (list.offsets().clone(), list.sizes().clone());
            let field = field.clone();
            Arc::new(ListViewArray::new(field, offsets, sizes, values, nulls))
        }
        LargeListView(field) => {
            let list = column.as_list_view::<i64>();
            let values = floored(list.values(), field.data_type());
            let (offsets, sizes) = (list.offsets().clone(), list.sizes().clone());
            let field = field.clone();
            Arc::new(LargeListViewArray::new(
                field, offsets, sizes, values, nulls,
            ))
        }
        Map(field, sorted) => {
            let map = column.as_map();
            let entries: ArrayRef = Arc::new(map.entries().clone());
            let entries = floored(&entries, field.data_type()).as_struct().clone();
            let offsets = map.offsets().clone();
            let field = field.clone();
            Arc::new(MapArray::new(field, offsets, entries, nulls, *sorted))
        }
        _ => column.clone(),
    }
}

/// `column` of a file in a folder that reads it as `ty`: [`floored`].
pub(crate) fn in_folder(column: &ArrayRef, ty: &DataType) -> ArrayRef {
    floored(column, &in_micros(column.data_type(), ty))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn time(unit: TimeUnit, zone: Option<&str>) -> DataType {
        DataType::Timestamp(unit, zone.map(Arc::from))
    }

    /// What files of these types are read as together, or none where that is refused: the same
    /// whichever comes first.
    fn one_table(types: &[DataType]) -> Option<DataType> {
        let mut orders: Vec<Vec<DataType>> = vec![vec![]];
        for ty in types {
            let with = |order: &Vec<DataType>, at: usize| {
                let mut order = order.clone();
                order.insert(at, ty.clone());
                order
            };
            orders = (orders.iter())
                .flat_map(|order| (0..=order.len()).map(|at| with(order, at)))
                .collect();
        }
        let mut answers = orders.iter().map(|order| match agreed(order) {
            Ok(ty) => Some(ty),
            Err([one, other]) => {
                assert_ne!(one, other, "{order:?}");
                assert!(!has(&one, &old()) && !has(&other, &old()), "{order:?}");
                None
            }
        });
        let first = answers.next().unwrap();
        assert!(answers.all(|answer| answer == first), "{types:?}");
        first
    }

    #[test]
    fn the_two_types_that_are_refused_are_the_two_that_clash() {
        use TimeUnit::{Microsecond, Nanosecond};
        let (ns, us) = (
            time(Nanosecond, Some("UTC")),
            time(Microsecond, Some("UTC")),
        );
        let clash = [ns.clone(), us.clone()];
        assert_eq!(agreed(&[old(), ns.clone(), us.clone()]), Err(clash.clone()));
        assert_eq!(agreed(&[ns.clone(), old(), us.clone()]), Err(clash));
        let text = [MICROS, DataType::Utf8];
        assert_eq!(agreed(&[old(), us, DataType::Utf8]), Err(text));
    }

    #[test]
    fn what_files_agree_on_does_not_hang_on_their_order() {
        use TimeUnit::{Microsecond, Millisecond, Nanosecond};
        let units = [Millisecond, Microsecond, Nanosecond];
        // The last is no zone, but a file can say it.
        let zones = [None, Some("UTC"), Some("+02:00"), Some("INT96")];
        let new = units.iter().flat_map(|u| zones.map(|z| time(*u, z)));
        let new: Vec<DataType> = new.chain([DataType::Utf8]).collect();
        let item = |ty| Arc::new(Field::new("item", ty, true));
        let wraps: [&dyn Fn(DataType) -> DataType; 8] = [
            &|ty| ty,
            &|ty| DataType::List(item(ty)),
            &|ty| DataType::LargeList(item(ty)),
            &|ty| DataType::FixedSizeList(item(ty), 2),
            &|ty| DataType::ListView(item(ty)),
            &|ty| DataType::LargeListView(item(ty)),
            &|ty| {
                DataType::Struct(
                    vec![
                        Field::new("n", DataType::Int8, true),
                        Field::new("t", ty, true),
                    ]
                    .into(),
                )
            },
            &|ty| DataType::Map(item(DataType::Struct(vec![item(ty)].into())), false),
        ];
        for wrap in wraps {
            let old = wrap(old());
            assert_eq!(one_table(std::slice::from_ref(&old)), Some(wrap(MICROS)));
            for a in &new {
                let with_old = match a {
                    DataType::Timestamp(Microsecond | Nanosecond, zone)
                        if matches!(zone.as_deref(), None | Some("UTC")) =>
                    {
                        Some(wrap(DataType::Timestamp(Microsecond, zone.clone())))
                    }
                    _ => None,
                };
                let a = wrap(a.clone());
                assert_eq!(one_table(&[old.clone(), a.clone()]), with_old, "{a}");
                for b in new.iter().map(|b| wrap(b.clone())) {
                    let same = (a == b).then(|| a.clone());
                    assert_eq!(one_table(&[a.clone(), b.clone()]), same, "{a}, {b}");
                    let want = if a == b { with_old.clone() } else { None };
                    let all = [old.clone(), a.clone(), b.clone()];
                    assert_eq!(one_table(&all), want, "{a}, {b}");
                }
            }
        }
    }

    #[test]
    fn digits_below_a_microsecond_are_left_out_wherever_they_are() {
        use arrow_array::{Array, TimestampMicrosecondArray, TimestampNanosecondArray};
        use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
        let nanos = TimestampNanosecondArray::from(vec![Some(-1), None, Some(1_999), Some(-1_001)]);
        let micros = TimestampMicrosecondArray::from(vec![Some(-1), None, Some(1), Some(-2)]);
        let nulls = || Some(NullBuffer::from(vec![true, false]));
        // Two rows each, the second of which is null, and the same again from the second on.
        let wrapped = |leaf: ArrayRef| -> Vec<ArrayRef> {
            let item = Arc::new(Field::new("item", leaf.data_type().clone(), true));
            let key = || Arc::new(Field::new("key", leaf.data_type().clone(), true));
            let fields = Fields::from(vec![key(), item.clone()]);
            let two = StructArray::new(fields.clone(), vec![leaf.clone(), leaf.clone()], None);
            let entries = Arc::new(Field::new("entries", DataType::Struct(fields), false));
            let (small, large) = (vec![0, 3, 4], vec![0i64, 3, 4]);
            let each: Vec<ArrayRef> = vec![
                Arc::new(two.slice(0, 2)),
                Arc::new(ListArray::new(
                    item.clone(),
                    OffsetBuffer::new(small.clone().into()),
                    leaf.clone(),
                    nulls(),
                )),
                Arc::new(LargeListArray::new(
                    item.clone(),
                    OffsetBuffer::new(large.into()),
                    leaf.clone(),
                    nulls(),
                )),
                Arc::new(FixedSizeListArray::new(
                    item.clone(),
                    2,
                    leaf.clone(),
                    nulls(),
                )),
                Arc::new(ListViewArray::new(
                    item.clone(),
                    ScalarBuffer::from(vec![1, 0]),
                    ScalarBuffer::from(vec![3, 2]),
                    leaf.clone(),
                    nulls(),
                )),
                Arc::new(LargeListViewArray::new(
                    item.clone(),
                    ScalarBuffer::from(vec![1i64, 0]),
                    ScalarBuffer::from(vec![3i64, 2]),
                    leaf.clone(),
                    nulls(),
                )),
                Arc::new(MapArray::new(
                    entries,
                    OffsetBuffer::new(small.into()),
                    two,
                    nulls(),
                    false,
                )),
                leaf.clone(),
            ];
            let later = each.iter().map(|array| array.slice(1, 1));
            let later: Vec<ArrayRef> = later.collect();
            each.into_iter().chain(later).collect()
        };
        let given = wrapped(Arc::new(nanos));
        for (nanos, micros) in given.iter().zip(wrapped(Arc::new(micros))) {
            assert_eq!(&in_folder(nanos, micros.data_type()), &micros);
            // And nothing else is changed.
            assert_eq!(&in_folder(nanos, nanos.data_type()), nanos);
            assert_eq!(&in_folder(nanos, &DataType::Utf8), nanos);
        }
    }
}
