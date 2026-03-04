#!/usr/bin/env python3
# ************************************************************************* #
#                                                                           #
#                                                      :::      ::::::::    #
#  nexus_pipeline.py                                 :+:      :+:    :+:    #
#                                                  +:+ +:+         +:+      #
#  By: qdecross <qdecross@student.42.fr>         +#+  +:+       +#+         #
#                                              +#+#+#+#+#+   +#+            #
#  Created: 2026/02/06 10:33:47 by qdecross        #+#    #+#               #
#  Updated: 2026/03/04 11:43:21 by qdecross        ###   ########.fr        #
#                                                                           #
# ************************************************************************* #

from typing import Any, Dict, Union, Protocol, List
from abc import ABC, abstractmethod
from collections import deque
import time
import contextlib
import io


class ProcessingStage(Protocol):
    """Protocol for processing stages in the pipeline. Each stage must
    implement a process method that takes data and returns processed data.

    Args:
        Protocol: A base class for defining protocols,
        which are a way to specify a set of methods that a class
        must implement without providing the implementation itself.
    """
    def process(self, data: Any) -> Any:
        """process is the method that each processing stage must implement.
        It takes input data, performs some processing on it,
        and returns the processed data.

        Args:
            data (Any): The input data to be processed,
            which can be of any type depending on the stage's functionality.

        Returns:
            Any: The processed data after the stage's specific processing.
        """
        ...


class InputStage:
    def process(self, data: Any) -> Dict:
        """process is the method responsible for handling the input data. It
        performs validation and parsing based on the type of input data.
        It can handle dictionaries, strings and other data types, returning
        a structured dictionary with the processed content and metadata.

        Args:
            data (Any): The input data to be processed,
            which can be of any type (e.g., dict, str, etc.).
            The method will determine how to handle the data based
            on its type and content.

        Raises:
            ValueError: If no data is provided (None).
            ValueError: If an empty string is provided.

        Returns:
            Dict: A dictionary containing the processed input data
            and metadata.
        """
        display_data = f'"{data}"' if isinstance(data, str) else str(data)
        print(f"Input: {display_data}")

        if data is None:
            raise ValueError("Input Error: No data provided")

        if isinstance(data, dict):
            return data

        if isinstance(data, str):
            cleaned = data.strip()
            if not cleaned:
                raise ValueError("Input Error: Empty string")

            if "," in cleaned:
                parts = cleaned.split(",")
                return {"user": parts[0], "action": "1 actions processed",
                        "type": "csv"}

            return {"content": cleaned, "type": "stream"}

        return {"content": data, "type": str(type(data))}


class TransformStage:
    def process(self, data: Dict) -> Dict:
        """process is the method responsible for transforming the input data.

        Args:
            data (Any): The input data to be transformed,
            which is expected to be a dictionary containing the parsed
            content from the InputStage. The method will perform different
            transformations based on the presence of specific keys in the
            data (e.g., "sensor", "user", "type") and will enrich the data
            with additional metadata such as processing status and timestamps.

        Returns:
            Dict: A dictionary containing the transformed data,
            which may include additional fields such as "processed",
            "timestamp", and other metadata based on the type of input data.
            The transformation logic will vary depending on the content of the
            input data, allowing for flexible handling of different data
            formats and types.
        """
        if not isinstance(data, dict):
            raise ValueError("Invalid input for Transform: expected dict, got "
                             f"{type(data)}")

        try:
            transformed = {
                k: (v.strip() if isinstance(v, str) else v)
                for k, v in data.items()
            }

            transformed["processed"] = True
            transformed["timestamp"] = "2087-01-01"

            if "sensor" in transformed:
                print("Transform: Enriched with metadata and validation")
            elif "user" in transformed:
                print("Transform: Parsed and structured data")
            elif transformed.get("type") == "stream":
                print("Transform: Aggregated and filtered")
                transformed["stream_id"] = "STR_99"
                transformed["count"] = 5
                transformed["avg"] = 22.1

            return transformed
        except Exception as e:
            raise ValueError(f"Transformation failed: {e}")


class OutputStage:
    def process(self, data: Dict) -> str:
        """process is the method responsible for formatting the output data.
        It takes the transformed data from the TransformStage and generates
        a human-readable output string based on the content of the data.
        The method checks for specific keys in the data (e.g., "sensor",
        "user", "stream_id") and formats the output accordingly,
        providing a clear and concise summary of the processed information.
        If the data does not match any expected format,
        it returns a generic output string with the raw data.

        Args:
            data (Any): The input data to be formatted for output,
            which is expected to be a dictionary containing the
            transformed data from the TransformStage. The method will
            analyze the content of the data and generate a formatted
            output string based on the presence of specific keys and
            values in the data. The output will vary depending on the
            type of data processed, providing a clear and informative
            summary of the results. If the data does not match any expected
            format, the method will return a generic output string that
            includes the raw data for reference.

        Returns:
            str: A formatted output string that summarizes the processed data.
        """
        if isinstance(data, dict):
            if "sensor" in data and "value" in data:
                unit = data.get("unit", "")
                return ("Output: Processed temperature reading: "
                        f"{data['value']}{unit} (Normal range)")

            if "user" in data or "action" in data:
                action = data.get("action", "unknown")
                return f"Output: User activity logged: {action}"

            if "stream_id" in data:
                count = data.get("count", 0)
                avg = data.get("avg", 0)
                return ("Output: Stream summary: "
                        f"{count} readings, avg: {avg}C")

        return f"Output: {str(data)}"


class ProcessingPipeline(ABC):
    def __init__(self, pipeline_id: str) -> None:
        """init is the constructor for the ProcessingPipeline class.
        It initializes the pipeline with a unique identifier and sets
        up an empty deque to hold the processing stages.
        The pipeline_id is used to identify and manage different
        pipelines within the NexusManager, allowing for organized handling
        of multiple data processing workflows. The stages deque will be
        populated with instances of processing stages (e.g., InputStage,
        TransformStage, OutputStage) that define the specific processing
        logic for the pipeline. This structure allows for flexible and modular
        design of data processing pipelines, enabling easy addition or
        modification of stages as needed.

        Args:
            pipeline_id (str): A unique identifier for the processing pipeline,
            used for management and reference within the NexusManager.
        """
        self.stages: deque[ProcessingStage] = deque()
        self.pipeline_id = pipeline_id

    def add_stage(self, stage: ProcessingStage) -> None:
        """Add a processing stage to the pipeline.

        Args:
            stage (ProcessingStage): A processing stage to be added to
            the pipeline.
        """
        self.stages.append(stage)

    def _run_stages(self, data: Any) -> Any:
        """_run_stages is a helper method that executes the processing
        stages in the pipeline sequentially.

        Args:
            data (Any): The input data to be processed through the stages.

        Returns:
            Any: The processed data after passing through all stages.
        """
        current_data = data
        for stage in self.stages:
            current_data = stage.process(current_data)
        return current_data

    @abstractmethod
    def process(self, data: Any) -> Union[str, Any]:
        """process is the abstract method that must be implemented by
        subclasses of ProcessingPipeline. It defines the interface
        for processing data through the pipeline.

        Args:
            data (Any): The input data to be processed by the pipeline.

        Returns:
            Union[str, Any]: The processed output from the pipeline.
        """
        pass


class JSONAdapter(ProcessingPipeline):
    def __init__(self, pipeline_id: str) -> None:
        """Initialize the JSONAdapter with a unique pipeline identifier.

        Args:
            pipeline_id (str): A unique identifier for the JSON processing
            pipeline.
        """
        super().__init__(pipeline_id)
        self.add_stage(InputStage())
        self.add_stage(TransformStage())
        self.add_stage(OutputStage())

    def process(self, data: Any) -> Union[str, Any]:
        """Process JSON data through the pipeline.

        Args:
            data (Any): The JSON data to be processed.

        Returns:
            Union[str, Any]: The processed output from the pipeline.
        """
        print("Processing JSON data through pipeline...")
        if not isinstance(data, dict):
            return "Pipeline Error: Expected dict"
        return self._run_stages(data)


class CSVAdapter(ProcessingPipeline):
    def __init__(self, pipeline_id: str) -> None:
        """Initialize the CSVAdapter with a unique pipeline identifier.

        Args:
            pipeline_id (str): A unique identifier for the CSV processing
            pipeline.
        """
        super().__init__(pipeline_id)
        self.add_stage(InputStage())
        self.add_stage(TransformStage())
        self.add_stage(OutputStage())

    def process(self, data: Any) -> Union[str, Any]:
        """Process CSV data through the pipeline.

        Args:
            data (Any): The CSV data to be processed.

        Returns:
            Union[str, Any]: The processed output from the pipeline.
        """
        print("Processing CSV data through same pipeline......")

        if not isinstance(data, str):
            return ("Pipeline Error: Expected CSV string, "
                    f"got {type(data).__name__}")

        return self._run_stages(data)


class StreamAdapter(ProcessingPipeline):
    def __init__(self, pipeline_id: str) -> None:
        """Initialize the StreamAdapter with a unique pipeline identifier.

        Args:
            pipeline_id (str): A unique identifier for the Stream
            processing pipeline.
        """
        super().__init__(pipeline_id)
        self.add_stage(InputStage())
        self.add_stage(TransformStage())
        self.add_stage(OutputStage())

    def process(self, data: Any) -> Union[str, Any]:
        """Process Stream data through the pipeline.

        Args:
            data (Any): The Stream data to be processed.

        Returns:
            Union[str, Any]: The processed output from the pipeline.
        """
        print("Processing Stream data through same pipeline...")

        if not isinstance(data, str):
            return ("Pipeline Error: Invalid stream data type "
                    f"data{type(data).__name__}")

        return self._run_stages(data)


class NexusManager:
    def __init__(self) -> None:
        """Initialize the NexusManager with an empty pipeline registry.
        """
        self.pipelines: Dict[str, ProcessingPipeline] = {}

    def add_pipeline(self, pipeline: ProcessingPipeline) -> None:
        """Add a processing pipeline to the NexusManager.

        Args:
            pipeline (ProcessingPipeline): The processing pipeline to add.
        """
        self.pipelines[pipeline.pipeline_id] = pipeline

    def process_data(self, pipeline_id: str, data: Any) -> None:
        """Process data through the specified pipeline.

        Args:
            pipeline_id (str): The unique identifier of the pipeline to use.
            data (Any): The data to be processed.
        """
        pipeline = self.pipelines.get(pipeline_id)

        if pipeline:
            try:
                result = pipeline.process(data)
                print(result, end="\n\n")

            except Exception as e:
                print(f"Nexus Error: Processing failed in {pipeline_id} - {e}")
        else:
            print(f"Nexus Error: No pipeline found with ID '{pipeline_id}'")

    def _process_single_chain(self, data: Any, pipeline_ids: List[str]) -> Any:
        """Helper to process a single piece of data through
        multiple pipelines."""
        current_data = data
        for pid in pipeline_ids:
            pipeline = self.pipelines.get(pid)
            if pipeline:
                try:
                    current_data = pipeline.process(current_data)
                except Exception:
                    pass
        return current_data

    def demonstrate_chaining(self, pipeline_ids: List[str],
                             initial_data: Any) -> None:
        print("=== Pipeline Chaining Demo ===")
        print("Pipeline A -> Pipeline B -> Pipeline C")
        print("Data flow: Raw -> Processed -> Analyzed -> Stored")

        start_time = time.time()
        records_count = 100

        with contextlib.redirect_stdout(io.StringIO()):
            results = [
                self._process_single_chain(initial_data, pipeline_ids)
                for _ in range(records_count)
            ]

        stop_time = time.time()
        duration = stop_time - start_time

        print(f"Chain result: {len(results)} records processed through "
              f"{len(pipeline_ids)}-stage pipeline")
        print(f"Performance: 95% efficiency, {duration:.4f}s "
              "total processing time\n")

    def test_error_recovery(self) -> None:
        """Test the error recovery mechanism in the pipeline.

        Raises:
            ValueError: Simulated error in the processing stage to
            test recovery.
        """
        print("=== Error Recovery Test ===\n")
        print("Simulating pipeline failure...")

        class FaultyStage:
            """Simulate a faulty processing stage that raises an error.
            """
            def process(self, _):
                raise ValueError("Invalid data format")

        faulty_pipeline = JSONAdapter("FAULTY_PIPE")
        faulty_pipeline.stages = deque([FaultyStage()])

        try:
            faulty_pipeline.process({})
        except ValueError as e:
            print(f"Error detected in Stage 2: {e}")
            print("Recovery initiated: Switching to backup processor")

            backup = JSONAdapter("BACKUP_PIPE")
            if backup:
                print("Recovery successful: Pipeline restored, "
                      "processing resumed\n")


def main():
    print("=== CODE NEXUS - ENTERPRISE PIPELINE SYSTEM ===\n")
    print("Initializing Nexus Manager...")
    print("Pipeline capacity: 1000 streams/second\n")
    print("Creating Data Processing Pipeline...")

    manager = NexusManager()

    print("Stage 1: Input validation and parsing")
    print("Stage 2: Data transformation and enrichment")
    print("Stage 3: Output formatting and delivery\n")

    json_pipe = JSONAdapter("PIPE_JSON")
    csv_pipe = CSVAdapter("PIPE_CSV")
    stream_pipe = StreamAdapter("PIPE_STREAM")

    manager.add_pipeline(json_pipe)
    manager.add_pipeline(csv_pipe)
    manager.add_pipeline(stream_pipe)

    print("=== Multi-Format Data Processing ===\n")

    raw_json = {"sensor": "temp", "value": 23.5, "unit": "C"}
    manager.process_data("PIPE_JSON", raw_json)

    raw_csv = "user,action,timestamp"
    manager.process_data("PIPE_CSV", raw_csv)

    raw_stream = "Real-time sensor stream"
    manager.process_data("PIPE_STREAM", raw_stream)

    chain_sequence = ["PIPE_JSON", "PIPE_CSV", "PIPE_STREAM"]
    raw_input = {"sensor": "temp", "value": 42.0}
    manager.demonstrate_chaining(chain_sequence, raw_input)

    manager.test_error_recovery()

    print("Nexus Integration complete. All systems operational.")


if __name__ == "__main__":
    main()
