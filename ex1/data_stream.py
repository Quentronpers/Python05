#!/usr/bin/env python3
# ************************************************************************* #
#                                                                           #
#                                                      :::      ::::::::    #
#  data_stream.py                                    :+:      :+:    :+:    #
#                                                  +:+ +:+         +:+      #
#  By: qdecross <qdecross@student.42.fr>         +#+  +:+       +#+         #
#                                              +#+#+#+#+#+   +#+            #
#  Created: 2026/02/05 14:02:06 by qdecross        #+#    #+#               #
#  Updated: 2026/02/06 09:55:17 by qdecross        ###   ########.fr        #
#                                                                           #
# ************************************************************************* #

from typing import Any, List, Dict, Union, Optional
from abc import ABC, abstractmethod


class DataStream(ABC):

    def __init__(self, stream_id: str):
        self.stream_id = stream_id

    @abstractmethod
    def process_batch(self, data_batch: List[Any]) -> str:
        """process a batch of data and return a summary string.

        Args:
            data_batch (List[Any]): A list of data items to be processed,
                                    type depends on the stream

        Returns:
            str: A summary string of the processed batch
        """
        pass

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        """filter the data batch based on optional criteria and return
            the filtered list.

        Args:
            data_batch (List[Any]): A list of data items to be filtered,
            criteria (Optional[str], optional): a filtering criteria string.
                                                Defaults to None.

        Returns:
            List[Any]: The filtered list of data items.
        """
        if criteria is None:
            return data_batch
        return data_batch

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        """return a dictionary of statistics about the stream,
            such as stream_id and type.

        Returns:
            Dict[str, Union[str, int, float]]: A dictionary containing
                                                stream statistics.
        """
        return {
            "stream_id": self.stream_id,
            "type": "Generic Stream"
        }


class SensorStream(DataStream):

    def __init__(self, stream_id: str) -> None:
        """initialize the sensor stream with a unique stream_id and set the

        Args:
            stream_id (str): The unique identifier for the sensor stream.
        """
        super().__init__(stream_id)
        self.stream_type = "Environmental Data"

    def process_batch(self, data_batch: List[Any]) -> str:
        """process a batch of sensor data, extract temperature readings,
            and return a summary string.

        Args:
            data_batch (List[Any]): A list of sensor data items, expected to
                                    be strings in the format

        Returns:
            str: A summary string of the processed batch
        """
        print(f"Processing sensor batch: {data_batch}")

        temp_values: list = []
        total_readings: int = 0

        for item in data_batch:
            parts = item.split(":")
            key = parts[0].strip()
            try:
                value = float(parts[1].strip())
                total_readings += 1
                if key == "temp":
                    temp_values.append(value)
            except ValueError:
                continue
        count = len(temp_values)
        if temp_values:
            avg_val = sum(temp_values) / count
            return (f"Sensor analysis: {total_readings} readings processed, "
                    f"avg temp: {avg_val:.2f}°C")
        else:
            return (f"Sensor analysis: {total_readings} readings processed,"
                    " no temperature data")

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        """filter the sensor data batch based on optional criteria and return
            the filtered list. For example, if criteria is "high_priority",

        Args:
            data_batch (List[Any]): A list of sensor data items to be filtered,
            criteria (Optional[str], optional): a filtering criteria string.
                                                Defaults to None.

        Returns:
            List[Any]: The filtered list of sensor data items.
        """
        if criteria == "high_priority":
            filtered = []
            for item in data_batch:
                if isinstance(item, str) and "temp" in item:
                    try:
                        val = float(item.split(":")[1].strip())
                        if val > 22.0:
                            filtered.append(item)
                    except ValueError:
                        continue
            return filtered
        return data_batch

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        """return a dictionary of statistics about the sensor stream,
            such as stream_id and type.

        Returns:
            Dict[str, Union[str, int, float]]: A dictionary containing
                                                stream statistics.
        """
        return {
            "stream_id": self.stream_id,
            "type": self.stream_type,
        }


class TransactionStream(DataStream):

    def __init__(self, stream_id: str) -> None:
        """Initialize a TransactionStream instance.

        Args:
            stream_id (str): The unique identifier for the transaction stream.
        """
        super().__init__(stream_id)
        self.stream_type = "Financial Data"

    def process_batch(self, data_batch: List[Any]) -> str:
        """process a batch of transaction data, calculate net flow
        and return a summary string.

        Args:
            data_batch (List[Any]): A list of transaction data items,
            expected to be strings in the format "action: amount" where
            action is "buy" or "sell" and amount is a numeric value.

        Returns:
            str: A summary string of the processed batch
        """
        print(f"Processing transaction batch: {data_batch}")

        count: int = 0
        net_flow: float = 0

        for item in data_batch:
            if not isinstance(item, str):
                continue

            try:
                if ":" in item:
                    parts = item.split(":")
                    action = parts[0].strip()
                    amount = float(parts[1].strip())

                    count += 1

                    if action == "buy":
                        net_flow += amount
                    elif action == "sell":
                        net_flow -= amount
            except ValueError:
                continue

        return (f"Transaction analysis: {count} operations, "
                f"net flow: {net_flow:+.0f} units")

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        """filter the transaction data batch based on optional criteria and
            return the filtered list. For example, if criteria is
            "high_priority", return only transactions with amounts greater
            than or equal to 100.

        Args:
            data_batch (List[Any]): A list of transaction data items
                                    to be filtered,
            criteria (Optional[str], optional): Filtering criteria.
                                                Defaults to None.

        Returns:
            List[Any]: The filtered list of transaction data items.
        """
        if criteria == "high_priority":
            filtered = []
            for item in data_batch:
                if isinstance(item, str) and ":" in item:
                    try:
                        amount = float(item.split(":")[1].strip())
                        if amount >= 100:
                            filtered.append(item)
                    except ValueError:
                        continue
            return filtered
        return data_batch

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        """return a dictionary of statistics about the transaction stream,
            such as stream_id and type.

        Returns:
            Dict[str, Union[str, int, float]]: A dictionary containing
            statistics about the transaction stream.
        """
        return {
            "stream_id": self.stream_id,
            "type": self.stream_type,
        }


class EventStream(DataStream):

    def __init__(self, stream_id: str):
        """Initialize an EventStream instance.

        Args:
            stream_id (str): The unique identifier for the event stream.
        """
        super().__init__(stream_id)
        self.stream_type = "System Events"

    def process_batch(self, data_batch: List[Any]) -> str:
        """Process a batch of event data.

        Args:
            data_batch (List[Any]): A list of event data items to be processed.

        Returns:
            str: A summary string of the processed batch
        """
        print(f"Processing event batch: {data_batch}")

        count: int = 0
        error_count: int = 0

        for item in data_batch:
            if isinstance(item, str):
                count += 1
                if "error" in item.lower():
                    error_count += 1

        return (f"Event analysis: {count} events, "
                f"{error_count} error detected")

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        """Filter the event data batch based on optional criteria and
            return the filtered list. For example, if criteria is
            "high_priority", return only events that contain the word "error".

        Args:
            data_batch (List[Any]): A list of event data items to be processed.
            criteria (Optional[str], optional): Filtering criteria.
            Defaults to None.
        Returns:
            List[Any]: The filtered list of event data items.
        """
        if criteria == "high_priority":
            return [x for x in data_batch if isinstance(x, str)
                    and "error" in x.lower()]
        return data_batch

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        return {
            "stream_id": self.stream_id,
            "type": self.stream_type,
        }


class StreamProcessor:

    def __init__(self) -> None:
        """Initialize the StreamProcessor with an empty registry of streams.
        """
        self.streams: Dict[str, DataStream] = {}

    def add_stream(self, stream: DataStream) -> None:
        """Add a stream to the processor registry.

        Args:
            stream (DataStream): An instance of a DataStream subclass to be
            added to the processor.
        """
        self.streams[stream.stream_id] = stream

    def process_streams(self, inputs: Dict[str, List[Any]],
                        batch_id: int = 1) -> None:
        """process a batch of streams.

        Args:
            inputs (Dict[str, List[Any]]): A dictionary where keys are stream
            IDs and values are lists of data items to be processed
            for each stream.
            batch_id (int, optional): The batch number for dynamic display.
            Defaults to 1.
        """
        print(f"Batch {batch_id} Results:")

        for stream_id, data_batch in inputs.items():
            stream = self.streams.get(stream_id)
            if stream:
                result = stream.process_batch(data_batch)

                clean_result = result.replace("Sensor analysis: ",
                                              "- Sensor data: ")\
                                     .replace("Transaction analysis: ",
                                              "- Transaction data: ")\
                                     .replace("Event analysis: ",
                                              "- Event data: ")
                print(clean_result)

        filter_res = []

        for stream_id, data_batch in inputs.items():
            stream = self.streams.get(stream_id)
            if stream:
                high_prio = stream.filter_data(data_batch,
                                               criteria="high_priority")
                count = len(high_prio)

                if count > 0:
                    if isinstance(stream, SensorStream):
                        filter_res.append(f"{count} critical sensor alerts")
                    elif isinstance(stream, TransactionStream):
                        filter_res.append(f"{count} large transaction")
                    elif isinstance(stream, EventStream):
                        filter_res.append(f"{count} critical errors")

        if filter_res:
            print("\nStream filtering active: High-priority data only")
            print(f"Filtered results: {', '.join(filter_res)}")


def main():

    print("=== CODE NEXUS - POLYMORPHIC STREAM SYSTEM ===\n")

    print("Initializing Sensor Stream...")
    sensor = SensorStream("SENSOR_001")
    s_stats = sensor.get_stats()
    print(f"Stream ID: {s_stats['stream_id']}, Type: {s_stats['type']}")
    print(sensor.process_batch([
        "temp: 22.5",
        "humidity: 65",
        "pressure: 1013"
    ]))
    print("")

    print("Initializing Transaction Stream...")
    trans = TransactionStream("TRANS_001")
    t_stats = sensor.get_stats()
    print(f"Stream ID: {t_stats['stream_id']}, Type: {t_stats['type']}")
    print(trans.process_batch([
        "buy: 100",
        "sell: 150",
        "buy: 75"
    ]))
    print("")

    print("Initializing Event Stream...")
    event = EventStream("EVENT_001")
    e_stats = sensor.get_stats()
    print(f"Stream ID: {e_stats['stream_id']}, Type: {e_stats['type']}")
    print(event.process_batch([
        "login",
        "error",
        "logout"
    ]))
    print("")

    processor = StreamProcessor()

    sensor = SensorStream("SENSOR_001")
    trans = TransactionStream("TRANS_001")
    event = EventStream("EVENT_001")

    processor.add_stream(sensor)
    processor.add_stream(trans)
    processor.add_stream(event)

    print("=== Polymorphic Stream Processing ===")
    print("Processing mixed stream types through unified interface...\n")

    batch_1 = {
        "SENSOR_001": ["temp: 22.5", "humidity: 60"],
        "TRANS_001": ["buy: 10", "sell: 5"],
        "EVENT_001": ["login", "logout"]
    }

    batch_2 = {
        "SENSOR_001": ["temp: 28.0", "temp: 30.5", "pressure: 1013"],
        "TRANS_001": ["buy: 5000", "sell: 20"],
        "EVENT_001": ["error: Disk full", "login"]
    }

    stream_data = [batch_1, batch_2]

    for i, batch in enumerate(stream_data, 1):
        processor.process_streams(batch, batch_id=i)
        print("")

    print("All streams processed successfully. Nexus throughput optimal.")


if __name__ == "__main__":
    main()
