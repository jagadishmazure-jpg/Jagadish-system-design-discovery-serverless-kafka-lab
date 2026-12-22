import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from discoverykafka.scenario import run_scenario

if __name__ == "__main__":
    for line in run_scenario():
        print(line)
