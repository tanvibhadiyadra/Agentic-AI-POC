const fs = require('fs');

// Read template and result files
const template = fs.readFileSync('template.md', 'utf8');
const result = fs.readFileSync('analyze_result.json', 'utf8');
const jsonResult = JSON.parse(result);

// Initialize counters and error details
let totalFiles = Object.keys(jsonResult).length;
let totalErrors = 0;
let errorDetails = [];

// Process each file's errors
for (const [file, fileErrors] of Object.entries(jsonResult)) {
  const errors = fileErrors.errors.map(error => ({
    type_of_error: error.type_of_error,
    line_number: error.line_number,
    error: error.error
  }));

  totalErrors += fileErrors.total_error_count || 0;

  errorDetails.push({
    file,
    total_error_count: fileErrors.total_error_count || 0,
    errors
  });
}

// Generate error details in markdown format
const formattedErrorDetails = errorDetails.map(file => {
  const fileErrorsMarkdown = file.errors.map(error => 
    `- **Error Type:** ${error.type_of_error}\n  **Line Number:** ${error.line_number}\n  **Error Message:** ${error.error}`
  ).join('\n');

  return `### File: ${file.file}\n**Total Possible Top Level Code Count:** ${file.total_error_count}\n\n${fileErrorsMarkdown}`;
}).join('\n\n');

// Replace placeholders in the template
const comment = template
  .replace("{{total_files}}", totalFiles)
  .replace("{{total_errors}}", totalErrors)
  .replace("{{error_details}}", formattedErrorDetails);

// Write the comment to a file
fs.writeFileSync('comment.md', comment);

// Log the result
console.log(comment);
