from agent.tools.execute_tool import execute_pipeline

print("\n========== EXECUTION APPROVAL TEST ==========")

# Test 1: Without approval
print("\nTEST 1: Execution without approval")

result = execute_pipeline(input_path="data/input/customers.csv", approved=False)

print(result)

assert result["status"] == "BLOCKED"

print("\nTEST 1 PASSED: Execution was blocked.")

print("\nTEST 2: Approval gate verification")

# We deliberately do not execute the pipeline here.
print("Execution requires explicit approval=True.")
print("Actual pipeline execution will be tested separately.")
