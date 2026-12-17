
import json

from pyflink.common import Types
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment

from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema
)


# Accept ride booking events only
def is_ride_request(event_string):

    try:
        event = json.loads(event_string)

        # Ignore ride status updates
        if event.get("event") == "RIDE_STATUS_UPDATED":
            return False

        # Support both current and older test messages
        area = event.get("pickup_area") or event.get("area")

        return bool(area)

    except (json.JSONDecodeError, TypeError):
        return False


# Extract pickup area
def extract_area(event_string):

    event = json.loads(event_string)

    area = event.get("pickup_area") or event.get("area")

    return area, 1


# Update area-wise running count
def update_count(old_value, new_value):

    return (
        old_value[0],
        old_value[1] + new_value[1]
    )


# Convert analytics into JSON
def convert_to_json(item):

    analytics = {
        "area": item[0],
        "request_count": item[1],
        "window_start": "running-total"
    }

    return json.dumps(analytics)


def main():

    env = StreamExecutionEnvironment.get_execution_environment()

    env.set_parallelism(1)

    # Kafka Source
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers("kafka:29092")
        .set_topics("ride-events")
        .set_group_id("rideflow-flink-group")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    # Read Kafka messages
    stream = env.from_source(
        source,
        WatermarkStrategy.no_watermarks(),
        "Ride Events Source"
    )

    # Keep only ride booking events
    ride_requests = stream.filter(is_ride_request)

    # Extract pickup area
    area_stream = ride_requests.map(
        extract_area,
        output_type=Types.TUPLE([
            Types.STRING(),
            Types.LONG()
        ])
    )

    # Group by area and calculate running count
    count_stream = (
        area_stream
        .key_by(lambda item: item[0])
        .reduce(update_count)
    )

    # Convert analytics into JSON
    json_stream = count_stream.map(
        convert_to_json,
        output_type=Types.STRING()
    )

    # Kafka Sink
    sink = (
        KafkaSink.builder()
        .set_bootstrap_servers("kafka:29092")
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic("ride_analytics")
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .build()
    )

    # Publish analytics
    json_stream.sink_to(sink)

    # Execute Flink job
    env.execute("RideFlow Area Analytics")


if __name__ == "__main__":
    main()
