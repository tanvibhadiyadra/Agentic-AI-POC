import os
import ast
import sys
import re

IGNORE_PREFIXES = ["default_args", "dag"]


def check_top_level_code(script_path):
    """Checks for top-level code in a script and filters lines."""
    error_list = []
    # Ensure the script exists before proceeding
    if not os.path.exists(script_path):
        print(f"Error: Script not found at path '{script_path}'")
        return error_list

    try:
        # Open and read the script
        with open(script_path, 'r') as file:
            code = file.read()
            tree = ast.parse(code)  # Parse the script using AST

        # Iterate over top-level nodes in the script
        for node in tree.body:
            # Check for allowed top-level node types
            if not isinstance(node, (ast.FunctionDef, ast.ClassDef, ast.Import, ast.ImportFrom, ast.With)) and not (
                isinstance(node, ast.Expr) and isinstance(node.value, ast.Call) and isinstance(node.value.func, ast.Name) and node.value.func.id == "task"
            ):
                # Unparse the node to a string representation
                try:
                    error_description = ast.unparse(node)
                except AttributeError:
                    # For Python versions below 3.9, use a different approach
                    from astunparse import unparse
                    error_description = unparse(node).strip()

                # Check if the error_description matches ignore prefixes
                should_ignore = any(
                    error_description.startswith(prefix)
                    for prefix in IGNORE_PREFIXES
                )

                # Additional checks for ignoring task chaining patterns
                if not should_ignore:
                    if (
                        ">>" in error_description or  # Ignore any line with `>>`
                        "<<" in error_description or  # Ignore any line with `<<`
                        "Operator" in error_description or  # Ignore lines containing "Operator"
                        "Sensor" in error_description or  # Ignore lines containing "sensor"
                        "Variable" in error_description or
                        re.match(r"^\w+\s>>\s\w+$", error_description) or  # Matches simple chaining: task1 >> task2
                        re.match(r"^\w+$", error_description) or
                        re.match(r"^\w+\s>>\s\[.*\]\s>>\s\w+$", error_description)  # Matches complex chaining: task1 >> [task2, task3] >> task4
                        or re.match(
                            r"^[\w\s,]+=\s*create_\w+\(",
                            error_description,
                        )  # Task chain helpers: a, b = create_*_chain(dag)
                        or re.match(
                            r"^\w+\s*=\s*generate_\w+\(",
                            error_description,
                        )  # TaskGroup factories: tg = generate_parallel_tasks()
                        or "_chain(" in error_description
                    ):
                        should_ignore = True

                # If not ignored, add the error to the list
                if not should_ignore:
                    error_list.append((error_description, type(node).__name__, node.lineno))

    except Exception as e:
        print(f"Error while processing the script: {e}")

    return error_list


if __name__ == "__main__":
    files = sys.argv[1:]
    # Check top-level code in each script
    errors_by_file = {}
    for file_path in files:
        errors = check_top_level_code(file_path)
        if errors:
            errors_by_file[file_path] = errors

    # Print errors grouped by file name
    for file_path, errors in errors_by_file.items():
        print("Possible Top Level Code in your File")
        print(f"---------------------------------File Name: {file_path}----------------------------------------------")
        print("File Name:", file_path)
        print("Total Errors:", len(errors))
        print("")
        for i, error in enumerate(errors, 1):
            print(f"Error {i}:")
            print("    Error:", error[0])
            print("    Line Number:", error[2])
            print("    Type:", error[1])
            print("")
