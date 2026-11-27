---
description: When a data ingestion task fails, this file describes how to handle the error and report it to the user.
applyTo: When a  databricks or python data ingestion task fails
---

<!-- Tip: Use /create-instructions in chat to generate content with agent assistance -->

For clear, low-risk ingestion code defects, inspect logs and source data read-only, make the smallest fix, run focused checks and bundle validation, and report the result. Ask before changing data-handling behavior, modifying source data or permissions, or taking other ambiguous actions. Never modify SharePoint files or folders. Deploy only the affected job when I request it, and never run a job unless I explicitly ask.