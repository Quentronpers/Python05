#!/usr/bin/env python3
# ************************************************************************* #
#                                                                           #
#                                                      :::      ::::::::    #
#  stream_processor.py                               :+:      :+:    :+:    #
#                                                  +:+ +:+         +:+      #
#  By: qdecross <qdecross@student.42.fr>         +#+  +:+       +#+         #
#                                              +#+#+#+#+#+   +#+            #
#  Created: 2026/03/04 11:24:21 by qdecross        #+#    #+#               #
#  Updated: 2026/03/04 11:24:45 by qdecross        ###   ########.fr        #
#                                                                           #
# ************************************************************************* #

from typing import Any
from abc import ABC, abstractmethod


class DataProcessor(ABC):
    """Abstract base class for data processors."""

    def __init__(self, processor_name: str = "Generic"):
        print(f"Initializing {processor_name} Processor...")

    @abstractmethod
    def process(self, data: Any) -> str:
        """Process the data and return a formatted string result.

        Args:
            data (Any): The input data to be processed.

        Returns:
            str: The formatted output string result.
        """
        pass

    @abstractmethod
    def validate(self, data: Any) -> bool:
        """Validate the input data for this processor.

        Args:
            data (Any): The input data to be validated.

        Returns:
            bool: True if the data is valid, False otherwise.
        """
        pass

    def format_output(self, result: str) -> str:
        """Format the output result string.

        Args:
            result (str): The raw result string to be formatted.

        Returns:
            str: The formatted output string.
        """
        return f"Output: {result}"


class NumericProcessor(DataProcessor):
    def __init__(self):
        super().__init__("Numeric")

    def process(self, data: Any) -> str:
        """Process numeric data and return a summary."""
        print(f"Processing data: {data}")
        if not self.validate(data):
            return self.format_output("[Error] Invalid input\n")

        try:
            len_data = len(data)
            sum_data = sum(data)
            avg_data = sum_data / len_data
            return self.format_output(f"Processed {len_data} numeric values, "
                                      f"sum={sum_data}, avg={avg_data}\n")
        except (TypeError, ZeroDivisionError) as e:
            return self.format_output(f"[Error] Processing failed: {e}\n")

    def validate(self, data: Any) -> bool:
        """Validate if data is a list of numbers."""
        try:
            if not isinstance(data, list):
                return False

            if all(isinstance(x, (int, float)) for x in data):
                print("Validation: Numeric data verified")
                return True
            return False
        except Exception:
            return False


class TextProcessor(DataProcessor):
    def __init__(self):
        super().__init__("Text")

    def process(self, data: Any) -> str:
        """Process text data and return character/word counts."""
        print(f"Processing data: \"{data}\"")
        if not self.validate(data):
            return self.format_output("[Error] Invalid input\n")

        try:
            len_data = len(data)
            word_data = len(str(data).split())
            return self.format_output(f"Processed text: {len_data} characters,"
                                      f" {word_data} words\n")
        except AttributeError as e:
            return self.format_output(f"[Error] Processing failed: {e}\n")

    def validate(self, data: Any) -> bool:
        """Validate if data is a non-empty string."""
        try:
            if isinstance(data, str) and len(data) > 0:
                print("Validation: Text data verified")
                return True
            return False
        except Exception:
            return False


class LogProcessor(DataProcessor):
    def __init__(self):
        super().__init__("Log")

    def process(self, data: Any) -> str:
        """Process log string and format it based on severity."""
        print(f"Processing data: \"{data}\"")
        if not self.validate(data):
            return self.format_output("[Error] Invalid log format\n")

        try:
            parts = str(data).split(":", 1)
            level = parts[0].strip()
            message = parts[1].strip()

            prefix = "[ALERT]" if "ERROR" in level else "[INFO]"

            return self.format_output(f"{prefix} {level} level detected:"
                                      f" {message}\n")
        except (AttributeError, IndexError) as e:
            return self.format_output(f"[Error] Processing failed: {e}\n")

    def validate(self, data: Any) -> bool:
        """Validate if data is a string containing a colon separator."""
        try:
            if isinstance(data, str) and ":" in data:
                print("Validation: Log entry verified")
                return True
            return False
        except Exception:
            return False


def main():
    """Main function to demonstrate the DataProcessor implementations."""
    print("CODE NEXUS DATA PROCESSOR FOUNDATION\n")

    num_proc = NumericProcessor()
    print(num_proc.process([1, 2, 3, 4, 5]))

    text_proc = TextProcessor()
    print(text_proc.process("Hello Nexus World"))

    log_proc = LogProcessor()
    print(log_proc.process("ERROR: Connection timeout"))

    print("=== Polymorphic Processing Demo ===")
    print("Processing multiple data types through same interface....")

    processors = [num_proc, text_proc, log_proc]

    inputs = [
        [1, 2, 3],
        "Hello World!",
        "INFO: System ready"
    ]

    for i, (processor, data) in enumerate(zip(processors, inputs)):
        result_str = processor.process(data)
        clean_result = result_str.replace("Output: ", "").strip()
        print(f"Result {i+1}: {clean_result}")

    print("\nFoundation systems online. Nexus ready for advanced streams.")


if __name__ == "__main__":
    main()
