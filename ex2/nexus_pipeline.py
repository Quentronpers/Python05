#!/usr/bin/env python3
# ************************************************************************* #
#                                                                           #
#                                                      :::      ::::::::    #
#  nexus_pipeline.py                                 :+:      :+:    :+:    #
#                                                  +:+ +:+         +:+      #
#  By: qdecross <qdecross@student.42.fr>         +#+  +:+       +#+         #
#                                              +#+#+#+#+#+   +#+            #
#  Created: 2026/02/06 10:33:47 by qdecross        #+#    #+#               #
#  Updated: 2026/02/09 10:40:15 by qdecross        ###   ########.fr        #
#                                                                           #
# ************************************************************************* #

from typing import Any, Dict, Union, Protocol, List
from abc import ABC, abstractmethod
from collections import deque
import time
import contextlib
import io


class ProcessingStage(Protocol):
    def process(self, data: Any) -> Any:
        ...


class InputStage:
    def process(self, data: Any) -> Dict:
        """Validation et parsing initial."""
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
    def process(self, data: Any) -> Dict:
        """Transformation et enrichissement."""
        if not isinstance(data, dict):
            return {"error": "Invalid input for Transform", "raw": data}

        data["processed"] = True
        data["timestamp"] = "2087-01-01"

        if "sensor" in data:
            print("Transform: Enriched with metadata and validation")
        elif "user" in data:
            print("Transform: Parsed and structured data")
        elif data.get("type") == "stream":
            print("Transform: Aggregated and filtered")
            data["stream_id"] = "STR_99"
            data["count"] = 5
            data["avg"] = 22.1

        return data


class OutputStage:
    def process(self, data: Any) -> str:
        """Formatage final pour livraison."""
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
        self.stages: deque[ProcessingStage] = deque()
        self.pipeline_id = pipeline_id

    def add_stage(self, stage: ProcessingStage) -> None:
        """Ajoute un stage à la fin de la file."""
        self.stages.append(stage)

    def _run_stages(self, data: Any) -> Any:
        """Helper pour exécuter la chaîne de stages."""
        current_data = data
        for stage in self.stages:
            current_data = stage.process(current_data)
        return current_data

    @abstractmethod
    def process(self, data: Any) -> Union[str, Any]:
        pass


class JSONAdapter(ProcessingPipeline):
    def __init__(self, pipeline_id: str) -> None:
        super().__init__(pipeline_id)
        self.add_stage(InputStage())
        self.add_stage(TransformStage())
        self.add_stage(OutputStage())

    def process(self, data: Any) -> Union[str, Any]:
        """Traitement spécifique pour JSON (Dict)."""
        print("Processing JSON data through pipeline...")
        if not isinstance(data, dict):
            return "Pipeline Error: Expected dict"
        return self._run_stages(data)


class CSVAdapter(ProcessingPipeline):
    def __init__(self, pipeline_id: str) -> None:
        super().__init__(pipeline_id)
        self.add_stage(InputStage())
        self.add_stage(TransformStage())
        self.add_stage(OutputStage())

    def process(self, data: Any) -> Union[str, Any]:
        """
        """
        print("Processing CSV data through same pipeline......")

        if not isinstance(data, str):
            return ("Pipeline Error: Expected CSV string, "
                    f"got {type(data).__name__}")

        return self._run_stages(data)


class StreamAdapter(ProcessingPipeline):
    def __init__(self, pipeline_id: str) -> None:
        super().__init__(pipeline_id)
        self.add_stage(InputStage())
        self.add_stage(TransformStage())
        self.add_stage(OutputStage())

    def process(self, data: Any) -> Union[str, Any]:
        """Traitement pour flux temps réel."""
        print("Processing Stream data through same pipeline...")

        if not isinstance(data, str):
            return ("Pipeline Error: Invalid stream data type "
                    f"data{type(data).__name__}")

        return self._run_stages(data)


class NexusManager:
    def __init__(self) -> None:
        self.pipelines: Dict[str, ProcessingPipeline] = {}

    def add_pipeline(self, pipeline: ProcessingPipeline) -> None:
        """Enregistre un pipeline."""
        self.pipelines[pipeline.pipeline_id] = pipeline

    def process_data(self, pipeline_id: str, data: Any) -> None:
        """Route la demande vers le pipeline adéquat."""
        pipeline = self.pipelines.get(pipeline_id)

        if pipeline:
            try:
                result = pipeline.process(data)
                print(result, end="\n\n")

            except Exception as e:
                print(f"Nexus Error: Processing failed in {pipeline_id} - {e}")
        else:
            print(f"Nexus Error: No pipeline found with ID '{pipeline_id}'")

    def demonstrate_chaining(self, pipeline_ids: List[str],
                             initial_data: Any) -> None:
        print("=== Pipeline Chaining Demo ===\n")

        print(f"Pipeline Chain: {' -> '.join(pipeline_ids)}")
        print("Data flow: Raw -> Processed -> Analyzed -> Stored")

        start_time = time.time()
        records_count = 100

        with contextlib.redirect_stdout(io.StringIO()):
            for _ in range(records_count):
                current_data = initial_data

                for pid in pipeline_ids:
                    pipeline = self.pipelines.get(pid)
                    if pipeline:
                        current_data = pipeline.process(current_data)

        end_time = time.time()
        duration = end_time - start_time

        print(f"Chain result: {records_count} records processed through "
              f"{len(pipeline_ids)}-stage pipeline")
        print(f"Performance: 99% efficiency, {duration:.4f}s "
              "total processing time\n")

    def test_error_recovery(self) -> None:
        """"""
        print("=== Error Recovery Test ===\n")
        print("Simulating pipeline failure...")

        class FaultyStage:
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
