"""
IMU Ontology Module.

This module defines the `IMU` model for Inertial Measurement Units.
It aggregates data from accelerometers and gyroscopes.

"""

from typing import Optional

from ..core import MosaicoField, Serializable
from ..data import HeaderMixin, Quaternion, Vector3d


class IMU(
    Serializable,
    HeaderMixin,  # Adds Header support
):
    """
    Inertial Measurement Unit data.

    This model aggregates raw or estimated motion data from accelerometers and
    gyroscopes, providing a high-frequency snapshot of an object's inertial state.

    Attributes:
        acceleration: Linear acceleration vector [ax, ay, az] in $m/s^2$.
        angular_velocity: Angular velocity vector [wx, wy, wz] in $rad/s$.
        orientation: Optional estimated orientation expressed as a quaternion.
        header (optional[Header]): Optional heading containing measurement metadata

    ### Querying with the **`.Q` Proxy**
    This class is fully queryable via the **`.Q` proxy**. You can filter IMU data based
    on physical thresholds or metadata within a [`QueryOntologyCatalog`][mosaicolabs.query.builders.QueryOntologyCatalog].

    Example:
        ```python
        from mosaicolabs import MosaicoClient, IMU, QueryOntologyCatalog

        with MosaicoClient.connect("localhost", 6726) as client:
            # Find high-acceleration events (e.g., impacts) on the X-axis
            qresponse = client.query(
                QueryOntologyCatalog(IMU.Q.acceleration.x.gt(15.0))
                .with_expression(IMU.Q.angular_velocity.z.gt(1.0)),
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

    acceleration: Vector3d = MosaicoField(
        description="Linear acceleration vector [ax, ay, az] in m/s^2."
    )
    """
    Linear acceleration component.

    Covariance follows the source format's conventions. In ROS data, if
    `acceleration.covariance` starts with `-1`, the measurement is unavailable
    and you should ignore the vector.

    ### Querying with the **`.Q` Proxy**
    Acceleration components are queryable through the `acceleration` field prefix.

    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `IMU.Q.acceleration.x` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |
    | `IMU.Q.acceleration.y` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |
    | `IMU.Q.acceleration.z` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |

    Example:
        ```python
        from mosaicolabs import MosaicoClient, IMU, QueryOntologyCatalog

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter for high-impact events
            qresponse = client.query(
                QueryOntologyCatalog(IMU.Q.acceleration.z.gt(19.6))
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

    angular_velocity: Vector3d = MosaicoField(
        description="Angular velocity vector [wx, wy, wz] in rad/s."
    )
    """
    Angular velocity component.

    Covariance follows the source format's conventions. In ROS data, if
    `angular_velocity.covariance` starts with `-1`, the measurement is unavailable
    and you should ignore the vector.

    ### Querying with the **`.Q` Proxy**
    Angular velocities components are queryable through the `angular_velocity` field prefix.

    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `IMU.Q.angular_velocity.x` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |
    | `IMU.Q.angular_velocity.y` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |
    | `IMU.Q.angular_velocity.z` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |

    Example:
        ```python
        from mosaicolabs import MosaicoClient, IMU, QueryOntologyCatalog

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter for high-turns events
            qresponse = client.query(
                QueryOntologyCatalog(IMU.Q.angular_velocity.z.gt(1.0))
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

    orientation: Optional[Quaternion] = MosaicoField(
        default=None,
        description="Estimated orientation [qx, qy, qz, qw].",
    )
    """
    Estimated orientation [qx, qy, qz, qw] (optional).
        
    ### Querying with the **`.Q` Proxy**
    Estimated orientation components are queryable through the `orientation` field prefix.

    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `IMU.Q.orientation.x` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |
    | `IMU.Q.orientation.y` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |
    | `IMU.Q.orientation.z` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |
    | `IMU.Q.orientation.w` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |

    Example:
        ```python
        from mosaicolabs import MosaicoClient, IMU, QueryOntologyCatalog

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter for orientation component values
            qresponse = client.query(
                QueryOntologyCatalog(IMU.Q.orientation.z.gt(0.707))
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
