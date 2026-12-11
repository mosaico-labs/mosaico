"""
Mixins Module.

This module provides helper classes used to inject standard
fields (covariance and variance) into ontology models via composition.
"""

from typing import Optional

from ..core import BaseModel, MosaicoField, MosaicoType
from .header import Header


class HeaderMixin(BaseModel):
    """
    A mixin that adds header fields.

    Recommended for sensors that provide a timestamp, a reference system or the number of produced samples.

    ### Dynamic Schema Injection
    This mixin uses the `__init_subclass__` hook to perform a **Schema Append** operation:

    1. It inspects the child class's existing `__msco_pyarrow_struct__`.
    2. It appends a `header` field.
    3. It reconstructs the final `pa.struct` for the class.

    Important: Collision Safety
        The mixin performs a collision check during class definition. If the child
        class already defines a `header` field in its PyArrow struct, a `ValueError`
        will be raised to prevent schema corruption.

    ### Querying with the **`.Q` Proxy** {: #queryability }
    When constructing a [`QueryOntologyCatalog`][mosaicolabs.query.builders.QueryOntologyCatalog],
    the class fields are queryable across any model inheriting from this mixin, according to the following table:

    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `<Model>.Q.header.timestamp.seconds` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |
    | `<Model>.Q.header.timestamp.nanoseconds` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |
    | `<Model>.Q.header.frame_id` | `String` | `.eq()`, `.match()`, `.in_()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.between()`, `.outside()` |
    | `<Model>.Q.header.sample_counter` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |

    Note: Universal Compatibility
        The `<Model>` placeholder adapts based on how the `HeaderMixin` is integrated into the data structure:

    Example:
        ```python
        from mosaicolabs import MosaicoClient, ForceTorque, QueryOntologyCatalog

        with MosaicoClient.connect("localhost", 6726) as client:
            # Find where the measure lasts at least 10 seconds
            qresponse = client.query(QueryOntologyCatalog(ForceTorque.Q.header.timestamp.seconds.gt(10.0)))

            # Inspect the response
            if qresponse is not None:
                # Results are automatically grouped by Sequence for easier data management
                for item in qresponse:
                    print(f"Sequence: {item.sequence.name}")
                    print(f"Topics: {[topic.name for topic in item.topics]}")

                    # Clusterize all topics within the sequence to extract the time intervals
                    clusters_dict = item.clusterize_all()

                    # Since clusterize_all() used default clustering_dt_ns, each topic will have
                    # just one cluster representing the first and last moment the query was satisfied
                    for t_name, clusters in clusters_dict.items():
                        print(f"{t_name}:\\n", "\\n".join(f"{cluster}" for cluster in clusters))
        ```
    """

    header: Optional[Header] = MosaicoField(
        nullable=True,
        default=None,
        description="Contains measure metadata like timestamp, reference frame and samples counter.",
    )
    """
    Measure header containing measurement timestamp and reference frame.

    ### Querying with the **`.Q` Proxy**
    Header components are queryable through the `header` field prefix.

    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `<Model>.Q.header.timestamp.seconds` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |
    | `<Model>.Q.header.timestamp.nanoseconds` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |
    | `<Model>.Q.header.frame_id` | `String` | `.eq()`, `.match()`, `.in_()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.between()`, `.outside()` |
    | `<Model>.Q.header.sample_counter` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |

    Example:
        ```python
        from mosaicolabs import MosaicoClient, ForceTorque, QueryOntologyCatalog

        with MosaicoClient.connect("localhost", 6726) as client:
            # Find where the measure lasts at least 10 seconds
            qresponse = client.query(QueryOntologyCatalog(ForceTorque.Q.header.timestamp.seconds.gt(10.0)))

            # Inspect the response
            if qresponse is not None:
                # Results are automatically grouped by Sequence for easier data management
                for item in qresponse:
                    print(f"Sequence: {item.sequence.name}")
                    print(f"Topics: {[topic.name for topic in item.topics]}")

                    # Clusterize all topics within the sequence to extract the time intervals
                    clusters_dict = item.clusterize_all()

                    # Since clusterize_all() used default clustering_dt_ns, each topic will have
                    # just one cluster representing the first and last moment the query was satisfied
                    for t_name, clusters in clusters_dict.items():
                        print(f"{t_name}:\\n", "\\n".join(f"{cluster}" for cluster in clusters))
        ```
    """


# ---- CovarianceMixin ----


class CovarianceMixin(BaseModel):
    """
    A mixin that adds uncertainty fields (`covariance` and `covariance_type`) to data models.

    This is particularly useful for complex sensors like IMUs, Odometry, or GNSS
    receivers that provide multidimensional uncertainty matrices along with
    their primary measurements.

    ### Dynamic Schema Injection
    This mixin uses the `__init_subclass__` hook to perform a **Schema Append** operation:

    1. It inspects the child class's existing `__msco_pyarrow_struct__`.
    2. It appends a `covariance` and `covariance_type` fields.
    3. It reconstructs the final `pa.struct` for the class.

    Important: Collision Safety
        The mixin performs a collision check during class definition. If the child
        class already defines a `covariance` or `covariance_type` field in its PyArrow struct, a `ValueError`
        will be raised to prevent schema corruption.

    Attributes:
        covariance: Optional list of 64-bit floats representing the covariance
            matrix, flattened row-major. Its size depends on the source of the data
            and is not checked.
        covariance_type: Optional 16-bit integer representing the covariance enum.

    ### Querying with the **`.Q` Proxy** {: #queryability }
    When constructing a [`QueryOntologyCatalog`][mosaicolabs.query.builders.QueryOntologyCatalog],
    the class fields are queryable across any model inheriting from this mixin, according to the following table:

    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `<Model>.Q.covariance_type` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |
    | `<Model>.Q.covariance.all()` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |
    | `<Model>.Q.covariance.any()` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |
    | `<Model>.Q.covariance.[i]` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |

    Note: Universal Compatibility
        The `<Model>` placeholder adapts based on how the `CovarianceMixin` is integrated into your data structure:

        * **Direct Inheritance**: Represents any class (e.g., [`Vector3d`][mosaicolabs.models.data.geometry.Vector3d],
            [`Quaternion`][mosaicolabs.models.data.geometry.Quaternion]) that inherits directly from `CovarianceMixin`.
        * **Composition (Nested Fields)**: When a complex model (like [`IMU`][mosaicolabs.models.sensors.IMU]) contains fields that are themselves covariance-aware,
            the proxy allows you to "drill down" to that specific attribute. For example, since [`IMU.acceleration`][mosaicolabs.models.sensors.IMU.acceleration] is a `Vector3d`,
            you access its covariance type via `IMU.Q.acceleration.covariance_type`.

    Example:
        ```python
        from mosaicolabs import MosaicoClient, IMU, QueryOntologyCatalog

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter IMU data by a specific acquisition second
            # `FROM_CALIBRATED_PROCEDURE` is some enum value defined by the user
            qresponse = client.query(
                QueryOntologyCatalog(IMU.Q.acceleration.covariance_type.eq(FROM_CALIBRATED_PROCEDURE))
            )

            # Inspect the response
            if qresponse is not None:
                # Results are automatically grouped by Sequence for easier data management
                for item in qresponse:
                    print(f"Sequence: {item.sequence.name}")
                    print(f"Topics: {[topic.name for topic in item.topics]}")
        ```
    """

    covariance: Optional[MosaicoType.list_(MosaicoType.float64)] = MosaicoField(
        default=None,
        nullable=True,
        description="The covariance matrix (flattened) of the data.",
    )
    """
    Optional list of 64-bit floats representing the covariance matrix, flattened
    row-major.

    Its size depends on the source of the data, and the SDK does not check it: a
    3x3 matrix holds 9 values, a 6x6 matrix 36.

    ### Querying with the **`.Q` Proxy**
    The covariance value is queryable via the `covariance` field, on any model integrating this
    mixin. Since it represents a list of values, use `all()`, `any()` or index access `[i]` to
    narrow down to the list element and compose a correct expression.
        - <Model>.Q.covariance.all()       -> invalid expression
        - <Model>.Q.covariance.gt(1)       -> invalid expression
        - <Model>.Q.covariance.all().gt(1) -> valid expression

    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `<Model>.Q.covariance.all()` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |
    | `<Model>.Q.covariance.any()` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |
    | `<Model>.Q.covariance.[i]` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |

    Example:
        ```python
        from mosaicolabs import MosaicoClient, Vector3d, QueryOntologyCatalog

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter for measurements with at least one high-uncertainty covariance term
            qresponse = client.query(
                QueryOntologyCatalog(Vector3d.Q.covariance.any().gt(0.1))
            )

            # Inspect the response
            if qresponse is not None:
                # Results are automatically grouped by Sequence for easier data management
                for item in qresponse:
                    print(f"Sequence: {item.sequence.name}")
                    print(f"Topics: {[topic.name for topic in item.topics]}")

                    # Clusterize all topics within the sequence to extract the time intervals
                    clusters_dict = item.clusterize_all()

                    # Since clusterize_all() used default clustering_dt_ns, each topic will have
                    # just one cluster representing the first and last moment the query was satisfied
                    for t_name, clusters in clusters_dict.items():
                        print(f"{t_name}:\\n", "\\n".join(f"{cluster}" for cluster in clusters))
        ```
    """

    covariance_type: Optional[MosaicoType.int16] = MosaicoField(
        default=None,
        nullable=True,
        description="Enum integer representing the covariance parameterization.",
    )
    """
    Optional 16-bit integer representing the covariance enum.

    This field is injected into the model via composition, ensuring that sensor data is 
    paired with the optional covariance type attribute.

    ### Querying with the **`.Q` Proxy**

    The `covariance_type` field is fully queryable via the **`.Q` Proxy**. The `<Model>` placeholder
    in the path represents any Mosaico class that exposes covariance information, either directly or through its internal fields.

    | Field Access Path | Queryable Type | Supported Operators |
    | --- | --- | --- |
    | `<Model>.Q.covariance_type` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |

    The `<Model>` placeholder adapts based on how the `CovarianceMixin` is integrated into your data structure:

    * **Direct Inheritance**: Represents any class (e.g., [`Vector3d`][mosaicolabs.models.data.geometry.Vector3d], 
        [`Quaternion`][mosaicolabs.models.data.geometry.Quaternion]) that inherits directly from `CovarianceMixin`.
    * **Composition (Nested Fields)**: When a complex model (like [`IMU`][mosaicolabs.models.sensors.IMU]) contains fields that are themselves covariance-aware, 
        the proxy allows you to "drill down" to that specific attribute. For example, since [`IMU.acceleration`][mosaicolabs.models.sensors.IMU.acceleration] is a `Vector3d`, 
        you access its covariance type via `IMU.Q.acceleration.covariance_type`.

    Example: Filtering by Calibration Type
        This example demonstrates searching for data segments where the acceleration was derived from a specific calibrated procedure.

        ```python
        from mosaicolabs import MosaicoClient, IMU, QueryOntologyCatalog

        # Assume FROM_CALIBRATED_PROCEDURE is a user-defined integer constant
        with MosaicoClient.connect("localhost", 6726) as client:
            # Target the covariance_type nested within the acceleration field
            qbuilder = QueryOntologyCatalog(
                IMU.Q.acceleration.covariance_type.eq(FROM_CALIBRATED_PROCEDURE)
            )

            results = client.query(qbuilder)

            if results:
                for item in results:
                    print(f"Sequence: {item.sequence.name}")
                    print(f"Matching Topics: {[topic.name for topic in item.topics]}")

        ```
    """


# ---- VarianceMixin ----


class VarianceMixin(BaseModel):
    """
    A mixin that adds 1-dimensional uncertainty fields (`variance` and `variance_type`).

    Recommended for sensors with scalar uncertain outputs, such as ultrasonic
    rangefinders, temperature sensors, or individual encoders.

    ### Dynamic Schema Injection
    This mixin uses the `__init_subclass__` hook to perform a **Schema Append** operation:

    1. It inspects the child class's existing `__msco_pyarrow_struct__`.
    2. It appends a `variance` and `variance_type` field.
    3. It reconstructs the final `pa.struct` for the class.

    Important: Collision Safety
        The mixin performs a collision check during class definition. If the child
        class already defines a `variance` or `variance_type` field in its PyArrow struct, a `ValueError`
        will be raised to prevent schema corruption.

    ### Querying with the **`.Q` Proxy** {: #queryability }
    When constructing a [`QueryOntologyCatalog`][mosaicolabs.query.builders.QueryOntologyCatalog],
    the class fields are queryable across any model inheriting from this mixin, according to the following table:

    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `<Model>.Q.variance` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |
    | `<Model>.Q.variance_type` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |

    Note: Universal Compatibility
        The `<Model>` placeholder adapts based on how the `VarianceMixin` is integrated into the data structure:

        * **Direct Inheritance**: Used for classes like [`Pressure`][mosaicolabs.models.sensors.Pressure] or [`Temperature`][mosaicolabs.models.sensors.Temperature] that inherit directly from `VarianceMixin` to represent 1D uncertainty.
        * **Composition (Nested Access)**: If a complex model contains a field that is a subclass of `VarianceMixin`, the proxy allows you to traverse the hierarchy to that specific attribute.


    Example:
        ```python
        from mosaicolabs import MosaicoClient, Pressure, QueryOntologyCatalog

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter Pressure data by a specific variance value
            qresponse = client.query(
                QueryOntologyCatalog(Pressure.Q.variance.lt(0.76))
            )

            # Inspect the response
            if qresponse is not None:
                # Results are automatically grouped by Sequence for easier data management
                for item in qresponse:
                    print(f"Sequence: {item.sequence.name}")
                    print(f"Topics: {[topic.name for topic in item.topics]}")

            # Filter Pressure data by a specific variance type
            # `FROM_CALIBRATED_PROCEDURE` is some enum value defined by the user
            qresponse = client.query(
                QueryOntologyCatalog(Pressure.Q.variance_type.eq(FROM_CALIBRATED_PROCEDURE))
            )

            # Inspect the response
            if qresponse is not None:
                # Results are automatically grouped by Sequence for easier data management
                for item in qresponse:
                    print(f"Sequence: {item.sequence.name}")
                    print(f"Topics: {[topic.name for topic in item.topics]}")
        ```
    """

    variance: Optional[MosaicoType.float64] = MosaicoField(
        default=None, nullable=True, description="The variacne of the data."
    )
    """
    Optional 64-bit float representing the variance of the data.

    This field is injected into the model via composition, ensuring that sensor data is 
    paired with the optional variance attribute.

    ### Querying with the **`.Q` Proxy**
    The `variance` field is queryable with the **`.Q` Proxy**.

    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `<Model>.Q.variance` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |

    The `<Model>` placeholder adapts based on how the `VarianceMixin` is integrated into the data structure:

    * **Direct Inheritance**: Used for classes like [`Pressure`][mosaicolabs.models.sensors.Pressure] or [`Temperature`][mosaicolabs.models.sensors.Temperature] that inherit directly from `VarianceMixin` to represent 1D uncertainty.
    * **Composition (Nested Access)**: If a complex model contains a field that is a subclass of `VarianceMixin`, the proxy allows you to traverse the hierarchy to that specific attribute.

    
    Example:
        ```python
        from mosaicolabs import MosaicoClient, Pressure, QueryOntologyCatalog

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter Pressure data by a specific acquisition second
            qresponse = client.query(
                QueryOntologyCatalog(Pressure.Q.variance.lt(0.76))
            )

            # Inspect the response
            if qresponse is not None:
                # Results are automatically grouped by Sequence for easier data management
                for item in qresponse:
                    print(f"Sequence: {item.sequence.name}")
                    print(f"Topics: {[topic.name for topic in item.topics]}")
        ```
    """

    variance_type: Optional[MosaicoType.int16] = MosaicoField(
        default=None,
        nullable=True,
        description="Enum integer representing the variance parameterization.",
    )
    """
    Optional 16-bit integer representing the variance parameterization.

    This field is injected into the model via composition, ensuring that sensor data is 
    paired with the optional covariance type attribute.

    ### Querying with the **`.Q` Proxy**

    The `variance_type` field is fully queryable via the **`.Q` Proxy**. 
    
    | Field Access Path | Queryable Type | Supported Operators |
    | --- | --- | --- |
    | `<Model>.Q.variance_type` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |

    The `<Model>` placeholder adapts based on how the `VarianceMixin` is integrated into the data structure:

    * **Direct Inheritance**: Used for classes like [`Pressure`][mosaicolabs.models.sensors.Pressure] or [`Temperature`][mosaicolabs.models.sensors.Temperature] that inherit directly from `VarianceMixin` to represent 1D uncertainty.
    * **Composition (Nested Access)**: If a complex model contains a field that is a subclass of `VarianceMixin`, the proxy allows you to traverse the hierarchy to that specific attribute.

    Example: Filtering by Precision
        The following examples demonstrate how to filter sensor data based on the magnitude of the variance or the specific procedure used to calculate it.

        ```python
        from mosaicolabs import MosaicoClient, Pressure, QueryOntologyCatalog

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter by variance threshold
            results = client.query(QueryOntologyCatalog(
                Pressure.Q.variance.lt(0.76)
            ))

            if results:
                for item in results:
                    print(f"Sequence: {item.sequence.name}")
                    print(f"Topics: {[topic.name for topic in item.topics]}")

        ```
    """
