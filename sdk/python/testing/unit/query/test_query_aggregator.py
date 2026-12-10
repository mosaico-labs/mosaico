from typing import List

import pytest

from mosaicolabs import IMU, MosaicoType, RobotJoint, Serializable
from mosaicolabs.models.data import RobotPath
from mosaicolabs.query import QueryOntologyCatalog
from mosaicolabs.query.generation.mixins import _QueryableNumeric
from mosaicolabs.query.queryable_fields import (
    QueryableBool,
    QueryableNumeric,
    QueryableString,
)


def test_numeric_aggregator():
    expr = IMU.Q.acceleration.x.max().gt(5.0)
    assert expr.aggregator == "max"
    expr = IMU.Q.acceleration.x.min().gt(5.0)
    assert expr.aggregator == "min"
    expr = IMU.Q.acceleration.x.range().gt(5.0)
    assert expr.aggregator == "range"
    expr = IMU.Q.acceleration.x.count().gt(5)
    assert expr.aggregator == "count"
    expr = IMU.Q.acceleration.x.count_valid().gt(5)
    assert expr.aggregator == "count_valid"
    expr = IMU.Q.acceleration.x.mean().gt(5.0)
    assert expr.aggregator == "mean"
    expr = IMU.Q.acceleration.x.var().gt(5.0)
    assert expr.aggregator == "var"
    expr = IMU.Q.acceleration.x.std().gt(5.0)
    assert expr.aggregator == "std"
    expr = IMU.Q.acceleration.x.first().gt(5.0)
    assert expr.aggregator == "first"
    expr = IMU.Q.acceleration.x.last().gt(5.0)
    assert expr.aggregator == "last"
    expr = IMU.Q.acceleration.x.rate().gt(5.0)
    assert expr.aggregator == "rate"


def test_string_aggregator():
    expr = QueryableString("imu.frame_id").max().gt("m")
    assert expr.aggregator == "max"
    expr = QueryableString("imu.frame_id").min().gt("m")
    assert expr.aggregator == "min"
    expr = QueryableString("imu.frame_id").first().eq("m")
    assert expr.aggregator == "first"
    expr = QueryableString("imu.frame_id").last().match("m*")
    assert expr.aggregator == "last"


def test_string_numeric_aggregator():
    # The count and the rate of a string field are numbers
    for aggregator, field in [
        ("count", QueryableString("imu.frame_id").count()),
        ("count_valid", QueryableString("imu.frame_id").count_valid()),
        ("rate", QueryableString("imu.frame_id").rate()),
    ]:
        assert isinstance(field, _QueryableNumeric)
        expr = field.gt(100)
        assert expr.key == "imu.frame_id"
        assert expr.aggregator == aggregator
        assert expr.value == 100

        with pytest.raises(TypeError):
            field.gt("100")


def test_string_has_no_moments_aggregator():
    for aggregator in ("mean", "var", "std"):
        with pytest.raises(AttributeError):
            getattr(QueryableString("imu.frame_id"), aggregator)()


def test_string_has_no_range_aggregator():
    with pytest.raises(AttributeError):
        QueryableString("imu.frame_id").range()


def test_bool_aggregator():
    expr = QueryableBool("roi.do_rectify").max().eq(True)
    assert expr.aggregator == "max"
    expr = QueryableBool("roi.do_rectify").min().eq(True)
    assert expr.aggregator == "min"


def test_bool_has_no_range_aggregator():
    with pytest.raises(AttributeError):
        QueryableBool("roi.do_rectify").range()


def test_aggregator_operand_type_is_validated():
    with pytest.raises(TypeError):
        IMU.Q.acceleration.x.max().gt("5")


def test_chained_aggregators_are_rejected():
    with pytest.raises(TypeError, match=r"already aggregated with 'max\(\)'"):
        IMU.Q.acceleration.x.max().min()
    with pytest.raises(TypeError, match=r"already aggregated with 'count_valid\(\)'"):
        IMU.Q.acceleration.x.count_valid().max()
    with pytest.raises(TypeError, match="already aggregated"):
        QueryableString("imu.frame_id").max().count()
    with pytest.raises(TypeError, match="already aggregated"):
        QueryableString("imu.frame_id").count().max()


def test_aggregator_does_not_modify_the_field():
    # A field stored in a variable can be aggregated and still compared plainly
    x = IMU.Q.acceleration.x
    assert x.max().lt(5).aggregator == "max"
    assert x.gt(0).aggregator is None
    assert x.min().lt(1).aggregator == "min"

    n = QueryableNumeric("imu.x")
    assert n.max().lt(1).aggregator == "max"
    assert n.min().lt(1).aggregator == "min"
    assert n.eq(1).aggregator is None

    # Also the aggregators returning a numeric field, e.g. the count of a string
    s = QueryableString("imu.frame_id")
    assert s.count().gt(1).aggregator == "count"
    expr = s.eq("a")
    assert expr.aggregator is None
    assert expr.value == "a"
    assert s.max().eq("a").aggregator == "max"


def test_aggregated_field_keeps_the_field_type():
    assert isinstance(QueryableNumeric("imu.x").max(), QueryableNumeric)
    assert isinstance(QueryableString("imu.frame_id").max(), QueryableString)
    assert isinstance(QueryableBool("imu.flag").max(), QueryableBool)


def test_nested_list_selectors_are_rejected():
    # The server supports a single list access expression per path
    with pytest.raises(TypeError, match="inside a list selected"):
        RobotPath.Q.poses.any().position.covariance.any()
    with pytest.raises(TypeError, match="inside a list selected"):
        RobotPath.Q.poses.all().position.covariance.all()
    with pytest.raises(TypeError, match="inside a list selected"):
        RobotPath.Q.poses[0].position.covariance[2]
    # ... nor aggregates a list inside a selected list
    with pytest.raises(TypeError, match="not supported on list elements selected"):
        RobotPath.Q.poses[0].position.covariance.max()


def test_nested_list_of_structs_aggregator():
    # A list inside a list of structs, both without selectors, aggregates all the
    # elements of the inner lists
    expr = RobotPath.Q.poses.position.covariance.max().lt(1.0)
    assert expr.key == f"{RobotPath.ontology_tag()}.poses.position.covariance"
    assert expr.aggregator == "max"


def test_deeply_nested_list_aggregator():
    class Cell(Serializable):
        values: List[List[List[float]]]

    class DeepLists(Serializable):
        tensor: MosaicoType.tensor3d(MosaicoType.float32)
        fixed_tensor: MosaicoType.tensor3d(MosaicoType.float32, 2, 3, 4)
        labels: List[List[List[List[str]]]]
        cells: List[Cell]

    tag = DeepLists.ontology_tag()

    # The aggregators work on the elements of the innermost lists, at any depth,
    # with the operators of their type
    expr = DeepLists.Q.tensor.max().lt(1.0)
    assert expr.key == f"{tag}.tensor"
    assert expr.aggregator == "max"
    expr = DeepLists.Q.fixed_tensor.range().lt(1.0)
    assert expr.key == f"{tag}.fixed_tensor"
    assert expr.aggregator == "range"
    expr = DeepLists.Q.labels.min().eq("a")
    assert expr.key == f"{tag}.labels"
    assert expr.aggregator == "min"
    with pytest.raises(TypeError, match="Invalid type"):
        DeepLists.Q.labels.max().gt(1.0)
    expr = DeepLists.Q.cells.values.max().lt(1.0)
    assert expr.key == f"{tag}.cells.values"
    assert expr.aggregator == "max"

    # The count compares as a number, whatever the type of the elements
    expr = DeepLists.Q.labels.count().gt(10)
    assert expr.aggregator == "count"


def test_aggregator_on_selected_list_element_is_rejected():
    # A list is aggregated as a whole, not its elements selected with a quantifier
    for field in (
        RobotJoint.Q.positions.any(),
        RobotJoint.Q.positions.all(),
        RobotJoint.Q.positions[0],
        QueryableNumeric("imu.values[?]"),
    ):
        with pytest.raises(TypeError, match="not supported on list elements selected"):
            field.max()


def test_match_on_aggregator():
    expr = QueryableString("imu.frame_id").max().match("a*")
    assert expr.aggregator == "max"
    assert expr.op == "match"


def test_query_accepts_plain_and_aggregated_expressions_on_same_field():
    query = QueryOntologyCatalog(
        IMU.Q.acceleration.x.gt(0.0),
        IMU.Q.acceleration.x.max().gt(5.0),
        IMU.Q.acceleration.x.min().lt(1.0),
    )

    assert len(query.expressions()) == 3


def test_outside_on_aggregator():
    expr = IMU.Q.acceleration.x.max().outside(0.0, 1.0)
    assert expr.aggregator == "max"
    assert expr.op == "outside"


def test_list_aggregator():
    expr = RobotJoint.Q.positions.max().lt(3.14)
    assert expr.key == f"{RobotJoint.ontology_tag()}.positions"
    assert expr.aggregator == "max"
    expr = RobotJoint.Q.positions.min().gt(0.0)
    assert expr.aggregator == "min"
    expr = RobotJoint.Q.positions.range().lt(1.0)
    assert expr.aggregator == "range"
    expr = RobotJoint.Q.positions.count().gt(10)
    assert expr.aggregator == "count"
    expr = RobotJoint.Q.positions.rate().gt(10)
    assert expr.aggregator == "rate"

    # On a list of strings the elements compare as strings, the count as a number
    expr = RobotJoint.Q.names.max().eq("joint9")
    assert expr.key == f"{RobotJoint.ontology_tag()}.names"
    assert expr.aggregator == "max"
    expr = RobotJoint.Q.names.count().gt(10)
    assert expr.aggregator == "count"


def test_list_of_structs_aggregator():
    expr = RobotPath.Q.poses.position.z.max().lt(1.0)
    assert expr.key == f"{RobotPath.ontology_tag()}.poses.position.z"
    assert expr.aggregator == "max"
    expr = RobotPath.Q.poses.position.z.count().gt(10)
    assert expr.aggregator == "count"


def test_unsupported_list_aggregator_is_rejected():
    with pytest.raises(AttributeError):
        RobotJoint.Q.positions.mean()
    with pytest.raises(AttributeError, match="is a list field"):
        RobotPath.Q.poses.position.z.mean()
    with pytest.raises(AttributeError, match="is a list field"):
        RobotPath.Q.poses.position.z.first()


def test_list_of_structs_field_without_aggregator_is_rejected():
    with pytest.raises(AttributeError, match="is a list field"):
        RobotPath.Q.poses.position.z.gt(1.0)
