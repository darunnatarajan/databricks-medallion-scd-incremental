import os
import sys
import time

# Spark and Python must agree on the time zone, or timestamps shift when collected.
os.environ["TZ"] = "UTC"
time.tzset()
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
