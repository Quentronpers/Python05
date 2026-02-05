#!/usr/bin/env python3
# ************************************************************************* #
#                                                                           #
#                                                      :::      ::::::::    #
#  stream_processor.py                               :+:      :+:    :+:    #
#                                                  +:+ +:+         +:+      #
#  By: qdecross <qdecross@student.42.fr>         +#+  +:+       +#+         #
#                                              +#+#+#+#+#+   +#+            #
#  Created: 2026/02/05 10:08:20 by qdecross        #+#    #+#               #
#  Updated: 2026/02/05 13:39:43 by qdecross        ###   ########.fr        #
#                                                                           #
# ************************************************************************* #

from typing import Any, List
from abc import ABC, abstractmethod


class DataProcessor(ABC):
    """Abstract base class for data processors."""
    @abstractmethod
    def process(self, data: Any) -> str:
        """Process the data and return a formatted string result.

        Args:
            data (Any): The input data to be processed, type depends on the
            processor implementation.

        Returns:
            str: The formatted output string result of processing the data.
        """
        pass

    @abstractmethod
    def validate(self, data: Any) -> bool:
        """Validate the input data for this processor.

        Args:
            data (Any): The input data to be validated, type depends
            on the processor implementation.

        Returns:
            bool: True if the data is valid for this processor, False otherwise
        """
        pass

    def format_output(self, result: str) -> str:
        """Format the output result string.

        Args:
            result (str): = The raw result string to be formatted.

        Returns:
            str: The formatted output string.
        """
        return f"Output: {result}"


class NumericProcessor(DataProcessor):
    def __init__(self):
        print("Initializing Numeric Processor...")

    def process(self, data: List[int]) -> str:
        """Process the data and return result string

            Args:
                data (List[int]): List of numeric values to process

            Returns:
                str: Formatted output string with processing results"""
        print(f"Processing data: {data}")
        if self.validate(data):
            len_data = len(data)
            sum_data = sum(data)
            avg_data = sum_data / len_data
            return self.format_output(f"Processed {len_data} numeric values, "
                                      f"sum={sum_data}, avg={avg_data}\n")
        else:
            return self.format_output("[Error] Invalid input\n")

    def validate(self, data: List[int]) -> bool:
        """Validate if data is appropriate for this processor

        Args:
            data (List[int]): The list of integers to validate.

        Returns:
            bool: True if the data is valid, False otherwise.
        """
        try:
            if not isinstance(data, list):
                return False
            for num in data:
                int(num)
            if len(data) >= 0:
                print("Validation: Numeric data verified")
                return True
            return False
        except (ValueError, TypeError):
            return False


class TextProcessor(DataProcessor):
    def __init__(self):
        print("Initializing Text Processor...")

    def process(self, data: str) -> str:
        """Process the text data and return a formatted output string.

        Args:
            data (str): The text data to be processed.

        Returns:
            str: The formatted output string result of processing the
            text data.
        """
        print(f"Processing data: \"{data}\"")
        if self.validate(data):
            len_data = len(data)
            word_data = len(data.split())
            return self.format_output(f"Processed text: {len_data} characters,"
                                      f" {word_data} words\n")
        else:
            return self.format_output("[Error] Invalid input\n")

    def validate(self, data: Any) -> bool:
        """Validate if data is appropriate for this processor

        Args:
            data (Any): The data to be validated.

        Returns:
            bool: True if the data is valid, False otherwise.
        """
        if isinstance(data, str) and len(data) > 0:
            print("Validation: Text data verified")
            return True
        return False


class LogProcessor(DataProcessor):
    def __init__(self):
        print("Initializing Log Processor...")

    def process(self, data: str) -> str:
        """Process the log data and return a formatted output string.

        Args:
            data (str): The log data to be processed.

        Returns:
            str: The formatted output string result of processing the log data.
        """
        print(f"Processing data: \"{data}\"")
        if self.validate(data):
            parts = data.split(":", 1)
            level = parts[0].strip()
            message = parts[1].strip()
            if "ERROR" in level:
                prefix = "[ALERT]"
            else:
                prefix = "[INFO]"

            return self.format_output(f"{prefix} {level} level detected:"
                                      f" {message}\n")
        else:
            return self.format_output("[Error] Invalid log format\n")

    def validate(self, data: Any) -> bool:
        """Validate if data is appropriate for this processor

        Args:
            data (Any): The data to be validated.

        Returns:
            bool: True if the data is valid, False otherwise.
        """
        if isinstance(data, str) and ":" in data:
            print("Validation: Log entry verified")
            return True
        return False


def main():
    """Main function to demonstrate the DataProcessor implementations
    and polymorphic processing.
    """
    print("=== CODE NEXUS - DATA PROCESSOR FOUNDATION ===\n")

    num_proc = NumericProcessor()
    print(num_proc.process([1, 2, 3, 4, 5]))

    text_proc = TextProcessor()
    print(text_proc.process("Hello Nexus World"))

    log_proc = LogProcessor()
    print(log_proc.process("ERROR: Connection timeout"))

    print("=== Polymorphic Processing Demo ===\n")
    print("Processing multiple data types through same interface...")

    processors = [num_proc, text_proc, log_proc]

    inputs = [
        [1, 2, 3],
        "Hello World!",
        "INFO: System ready"
    ]

    for i, (processor, data) in enumerate(zip(processors, inputs)):

        result_str = processor.process(data)
        clean_result = result_str.replace("Output: ", "")
        print(f"Result {i+1}: {clean_result}")

    print("Foundation systems online. Nexus ready for advanced streams.")


if __name__ == "__main__":
    main()
