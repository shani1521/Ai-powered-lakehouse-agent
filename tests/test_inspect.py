from agent.tools.inspect_dataset import inspect_dataset

result = inspect_dataset("data/input/customers.csv")

print("\n========== DATASET INSPECTION ==========")

for key, value in result.items():
    print(f"{key}: {value}")
