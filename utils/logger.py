# ============================================================================
# LOGGER UTILITY - CENTRALIZED LOGGING FOR MLOps PIPELINE
# ============================================================================
# Purpose: Single source of truth for all logging across the project
# All modules import from here to ensure consistent logging format and behavior
# Author: MLOps Team
# Version: 1.0

import logging
import os
from datetime import datetime
from pathlib import Path
from logging.handlers import RotatingFileHandler


class MLOpsLogger:
    """
    Centralized logger configuration for MLOps pipeline.
    
    Features:
    - File and console output
    - Rotating file handler (prevents huge log files)
    - Consistent formatting across all modules
    - Different log levels for different components
    - Timestamps in all logs
    - Execution tracking (start/end/errors)
    
    Usage:
        from utils.logger import MLOpsLogger
        logger = MLOpsLogger.get_logger(__name__)
        logger.info("Starting ETL pipeline")
    """
    
    # ===== CLASS VARIABLES =====
    _loggers = {}  # Cache loggers to avoid creating duplicates
    
    # ===== LOG DIRECTORIES =====
    PROJECT_ROOT = Path(__file__).parent.parent
    LOG_DIR = PROJECT_ROOT / "logs"
    
    # Create logs directory if it doesn't exist
    LOG_DIR.mkdir(exist_ok=True)
    
    # ===== LOG FILE PATHS =====
    MAIN_LOG_FILE = LOG_DIR / "pipeline.log"
    ERROR_LOG_FILE = LOG_DIR / "errors.log"
    DEBUG_LOG_FILE = LOG_DIR / "debug.log"
    
    # ===== LOG CONFIGURATION =====
    LOG_FORMAT = (
        "%(asctime)s | "
        "%(levelname)-8s | "
        "%(name)s | "
        "%(funcName)s():%(lineno)d | "
        "%(message)s"
    )
    
    DATE_FORMAT = "%Y-%m-%d %H:%M:%S"
    
    # Maximum log file size: 10MB
    MAX_BYTES = 10 * 1024 * 1024
    
    # Keep 5 backup log files
    BACKUP_COUNT = 5
    
    @classmethod
    def get_logger(cls, name: str, level=logging.INFO):
        """
        Get or create a logger with consistent configuration.
        
        Args:
            name (str): Logger name (usually __name__ from calling module)
            level (int): Logging level (default: INFO)
            
        Returns:
            logging.Logger: Configured logger instance
            
        Example:
            logger = MLOpsLogger.get_logger(__name__)
            logger = MLOpsLogger.get_logger(__name__, level=logging.DEBUG)
        """
        
        # Return cached logger if already exists
        if name in cls._loggers:
            return cls._loggers[name]
        
        # Create new logger
        logger = logging.getLogger(name)
        logger.setLevel(level)
        
        # Prevent duplicate handlers
        if logger.hasHandlers():
            return logger
        
        # ===== CONSOLE HANDLER (Terminal Output) =====
        console_handler = logging.StreamHandler()
        console_handler.setLevel(logging.INFO)
        console_formatter = logging.Formatter(cls.LOG_FORMAT, cls.DATE_FORMAT)
        console_handler.setFormatter(console_formatter)
        
        # ===== FILE HANDLER (Main Log) =====
        file_handler = RotatingFileHandler(
            cls.MAIN_LOG_FILE,
            maxBytes=cls.MAX_BYTES,
            backupCount=cls.BACKUP_COUNT
        )
        file_handler.setLevel(logging.DEBUG)
        file_formatter = logging.Formatter(cls.LOG_FORMAT, cls.DATE_FORMAT)
        file_handler.setFormatter(file_formatter)
        
        # ===== ERROR FILE HANDLER (Errors Only) =====
        error_handler = RotatingFileHandler(
            cls.ERROR_LOG_FILE,
            maxBytes=cls.MAX_BYTES,
            backupCount=cls.BACKUP_COUNT
        )
        error_handler.setLevel(logging.ERROR)
        error_formatter = logging.Formatter(cls.LOG_FORMAT, cls.DATE_FORMAT)
        error_handler.setFormatter(error_formatter)
        
        # ===== DEBUG FILE HANDLER (Debug Details) =====
        debug_handler = RotatingFileHandler(
            cls.DEBUG_LOG_FILE,
            maxBytes=cls.MAX_BYTES,
            backupCount=cls.BACKUP_COUNT
        )
        debug_handler.setLevel(logging.DEBUG)
        debug_formatter = logging.Formatter(cls.LOG_FORMAT, cls.DATE_FORMAT)
        debug_handler.setFormatter(debug_formatter)
        
        # Add all handlers to logger
        logger.addHandler(console_handler)
        logger.addHandler(file_handler)
        logger.addHandler(error_handler)
        logger.addHandler(debug_handler)
        
        # Cache the logger
        cls._loggers[name] = logger
        
        return logger
    
    @classmethod
    def log_pipeline_start(cls, pipeline_name: str):
        """
        Log pipeline start with clear visual separator.
        
        Args:
            pipeline_name (str): Name of the pipeline starting
        """
        logger = cls.get_logger(__name__)
        logger.info("=" * 100)
        logger.info(f"PIPELINE START: {pipeline_name}")
        logger.info(f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        logger.info("=" * 100)
    
    @classmethod
    def log_pipeline_end(cls, pipeline_name: str, status: str = "SUCCESS"):
        """
        Log pipeline completion with clear visual separator.
        
        Args:
            pipeline_name (str): Name of the pipeline ending
            status (str): Status message (SUCCESS, FAILED, etc.)
        """
        logger = cls.get_logger(__name__)
        logger.info("=" * 100)
        logger.info(f"PIPELINE END: {pipeline_name} | Status: {status}")
        logger.info(f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        logger.info("=" * 100)
    
    @classmethod
    def log_step(cls, step_number: int, step_name: str, total_steps: int = None):
        """
        Log a step in the pipeline with progress indicator.
        
        Args:
            step_number (int): Current step number
            step_name (str): Description of the step
            total_steps (int): Total number of steps (optional)
            
        Example:
            logger.log_step(1, "Data Extraction", total_steps=5)
            # Output: [STEP 1/5] Data Extraction
        """
        logger = cls.get_logger(__name__)
        if total_steps:
            logger.info(f"\n[STEP {step_number}/{total_steps}] {step_name}")
        else:
            logger.info(f"\n[STEP {step_number}] {step_name}")
    
    @classmethod
    def log_data_quality(cls, metric_name: str, before: int, after: int, percentage: float = None):
        """
        Log data quality metrics (before/after record counts).
        
        Args:
            metric_name (str): Name of the operation
            before (int): Records before operation
            after (int): Records after operation
            percentage (float): Percentage change (calculated if not provided)
            
        Example:
            logger.log_data_quality("Outlier Removal", before=10000, after=9500)
            # Output: [QUALITY] Outlier Removal | Before: 10000 | After: 9500 | Changed: 500 (5.00%)
        """
        logger = cls.get_logger(__name__)
        if percentage is None and before > 0:
            percentage = ((before - after) / before) * 100
        
        logger.info(
            f"[QUALITY] {metric_name} | "
            f"Before: {before:,} | After: {after:,} | "
            f"Changed: {before - after:,} ({percentage:.2f}%)"
        )
    
    @classmethod
    def log_file_operation(cls, operation: str, file_path: str, status: str = "SUCCESS"):
        """
        Log file read/write operations.
        
        Args:
            operation (str): Type of operation (READ, WRITE, DELETE, etc.)
            file_path (str): Path to the file
            status (str): Operation status
            
        Example:
            logger.log_file_operation("WRITE", "data/processed/output.parquet", "SUCCESS")
        """
        logger = cls.get_logger(__name__)
        logger.info(f"[FILE] {operation} | Path: {file_path} | Status: {status}")
    
    @classmethod
    def log_execution_time(cls, function_name: str, elapsed_time: float, unit: str = "seconds"):
        """
        Log function execution time.
        
        Args:
            function_name (str): Name of the function
            elapsed_time (float): Time taken
            unit (str): Time unit (seconds, minutes, hours)
            
        Example:
            logger.log_execution_time("load_data()", elapsed_time=45.23)
        """
        logger = cls.get_logger(__name__)
        logger.info(f"[TIMING] {function_name} executed in {elapsed_time:.2f} {unit}")
    
    @classmethod
    def get_log_file_paths(cls):
        """
        Get paths to all log files.
        
        Returns:
            dict: Dictionary with log file paths
        """
        return {
            "main": str(cls.MAIN_LOG_FILE),
            "error": str(cls.ERROR_LOG_FILE),
            "debug": str(cls.DEBUG_LOG_FILE),
            "log_dir": str(cls.LOG_DIR)
        }


# ============================================================================
# CONTEXT MANAGER FOR TIMING EXECUTION
# ============================================================================
# Use this to automatically log execution time of code blocks

class LogExecutionTime:
    """
    Context manager to log execution time of code blocks.
    
    Usage:
        with LogExecutionTime(logger, "data_loading"):
            # your code here
            ...
    """
    
    def __init__(self, logger, operation_name: str):
        self.logger = logger
        self.operation_name = operation_name
        self.start_time = None
    
    def __enter__(self):
        self.start_time = datetime.now()
        self.logger.info(f"[TIMING] Starting: {self.operation_name}")
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        elapsed = (datetime.now() - self.start_time).total_seconds()
        
        if exc_type is None:
            self.logger.info(f"[TIMING] Completed: {self.operation_name} ({elapsed:.2f}s)")
        else:
            self.logger.error(
                f"[TIMING] Failed: {self.operation_name} after {elapsed:.2f}s | "
                f"Error: {exc_type.__name__}: {exc_val}"
            )
        
        return False  # Don't suppress exceptions


# ============================================================================
# CONVENIENCE FUNCTIONS (Optional)
# ============================================================================
# Use these at module level for quick access without instantiation

def get_logger(name: str, level=logging.INFO):
    """Convenience function to get logger."""
    return MLOpsLogger.get_logger(name, level)


def log_pipeline_start(pipeline_name: str):
    """Convenience function to log pipeline start."""
    MLOpsLogger.log_pipeline_start(pipeline_name)


def log_pipeline_end(pipeline_name: str, status: str = "SUCCESS"):
    """Convenience function to log pipeline end."""
    MLOpsLogger.log_pipeline_end(pipeline_name, status)


# ============================================================================
# TEST/EXAMPLE USAGE
# ============================================================================
# Run this file directly to test the logger

if __name__ == "__main__":
    
    # Get logger
    logger = get_logger(__name__)
    
    # Test all logging types
    logger.info("This is an INFO message")
    logger.warning("This is a WARNING message")
    logger.error("This is an ERROR message")
    logger.debug("This is a DEBUG message")
    
    # Test pipeline logging
    log_pipeline_start("Test ETL Pipeline")
    
    # Test step logging
    MLOpsLogger.log_step(1, "Data Extraction", total_steps=5)
    MLOpsLogger.log_step(2, "Data Cleaning", total_steps=5)
    
    # Test data quality logging
    MLOpsLogger.log_data_quality("Duplicate Removal", before=10000, after=9800)
    MLOpsLogger.log_data_quality("Null Removal", before=9800, after=9500)
    
    # Test file operation logging
    MLOpsLogger.log_file_operation("READ", "data/raw/orders.csv", "SUCCESS")
    MLOpsLogger.log_file_operation("WRITE", "data/processed/orders_clean.parquet", "SUCCESS")
    
    # Test execution time logging
    MLOpsLogger.log_execution_time("load_all_data()", 23.45)
    
    # Test context manager
    with LogExecutionTime(logger, "heavy_computation"):
        import time
        time.sleep(2)
    
    # Log pipeline end
    log_pipeline_end("Test ETL Pipeline", status="SUCCESS")
    
    # Show log file paths
    print("\n" + "=" * 100)
    print("Log files created at:")
    for log_type, path in MLOpsLogger.get_log_file_paths().items():
        print(f"  {log_type}: {path}")
    print("=" * 100)
