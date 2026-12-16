# Operating the Dead Letter Queue (DLQ)
When a task in the Temporal server encounters a terminal error, it may be enqueued in the Dead Letter Queue (DLQ).
A terminal error is a non-retryable error, such as failing to deserialize data due to data corruption.
To effectively manage these DLQ messages, follow these steps:

## Configuration

### History Replication DLQ
To enable the DLQ for history replication tasks, set `history.enableHistoryReplicationDLQV2` to true.

### History Tasks DLQ
To enable the DLQ for non-replication history tasks, set `history.TaskDLQEnabled` to true.
You can specify the maximum number of task execution attempts with unexpected errors using the dynamic config
`history.TaskDLQUnexpectedErrorAttempts`. The task will be sent to DLQ after the specified number of attempts.

If you need to capture tasks that fail with specific errors, you can use the dynamic config
`history.TaskDLQErrorRules`. Every rule requires a nonblank, valid Go regexp in `ErrorPattern`. Rules can narrow
matches by namespace, task type, attempts, or how long the task has waited. All configured filters must match.
The regexp can match any substring of the error message unless you anchor it. Use `ErrorPattern: '.*'` to match any
error message within those filters. `ExpiryTime` limits how long the rule applies.
See [`TaskDLQErrorRule`](../../common/dynamicconfig/shared_constants.go) for field definitions.

`TaskTypes` accepts only protobuf enum names as strings. `MinAttempts` must be a nonnegative whole number within the
field's range. The example below matches both transfer workflow tasks and transfer activity tasks.

```yaml
history.TaskDLQErrorRules:
  - value:
      - ErrorPattern: '^(Workflow is busy\.|element iolock timeout)$'
        TaskTypes: ["TASK_TYPE_TRANSFER_WORKFLOW_TASK", "TASK_TYPE_TRANSFER_ACTIVITY_TASK"]
        MinAttempts: 2
        ExpiryTime: "2027-01-15T20:00:00Z"
    constraints: {}
```

Both error messages use the same task type, attempt, and expiry settings. The anchors require an exact match
against either message.

A rule is invalid if it contains an unknown field or an invalid field value, such as `MinAttempts: -1`.
A rule is also invalid if it omits the required `ErrorPattern`. If any rule in `history.TaskDLQErrorRules` is invalid,
History logs a warning tagged with the `history.TaskDLQErrorRules` key and ignores the entire list, including the valid
rules in it. A rule that cannot be decoded, such as one with an unknown field, logs "Failed to convert value, using default";
any other invalid rule logs "Ignoring invalid DLQ error rules".

Set `history.TaskDLQErrorRules` to `[]` to configure zero rules.

Before setting `history.TaskDLQErrorRules`, add a JSON case containing the complete proposed list under that key in
[`TestValidateTaskDLQErrorRules`](../../common/dynamicconfig/shared_constants_test.go). Run the following command to
validate the entire list. If a rule has an expiry, confirm that its cutoff is still in the future before applying it.

```sh
go test -tags test_dep ./common/dynamicconfig -run '^TestValidateTaskDLQErrorRules$' -v
```

After applying the configuration, check `task_dlq_error_rule_matches` for matches from `history.TaskDLQErrorRules`
by namespace and task type.

Omit `ExpiryTime` or set it to numeric `0` for a rule that never expires. To set a cutoff, use a future timestamp
such as `"2027-01-15T20:00:00Z"` in RFC3339 format, or a nonzero Unix timestamp in seconds.

Exercise caution when specifying the rules to avoid unintended matches, and remove them once the target tasks are in
the DLQ. Writing matched tasks to the DLQ requires `history.TaskDLQEnabled`.

`history.TaskDLQErrorPattern` has been removed. To migrate, put the same regular expression in the `ErrorPattern`
field of a `history.TaskDLQErrorRules` entry. Leave the other fields unset to match any namespace, task type, or
attempt without an expiration.

## Detection
There is a metric `dlq_writes`, which is incremented each time a message is enqueued to the DLQ.
You can use this to determine when a task encountered a terminal error and needs manual resolution.

https://github.com/temporalio/temporal/blob/1de185f3d615bb5e7876804e89aeb7086d16833e/common/metrics/metric_defs.go#L917-L920

## Identification
Search for `Task enqueued to DLQ` in the logs and inspect the `dlq-message-id`, `xdc-source-cluster`, `xdc-target-cluster`, `queue-task-type` and `wf-namespace(-id)?` tags.
The source and target cluster tags are different only for replication tasks.
The namespace tag may have a `-id` suffix if we were unable to determine the namespace name from its ID.

## Investigation
From the task type, get the corresponding DLQ type from this map:
1. transfer: 1
2. timer: 2
3. replication: 3
4. visibility: 4

You can list the DLQ messages using the command:
`tdbg dlq read --dlq-type {type}`. Substitute `{type}` with the integer value from step 3.
You can specify the maximum message ID to read using `--last-message-id` flag. 
In case of replication tasks, you can specify the source cluster using the flag `--cluster`.

Search `Marking task as terminally failed, will send to DLQ` in logs and find the terminal error that caused the task to be enqueued to the DLQ.

If you can't find the logs, you can list all DLQs using the command `tdbg dlq list` and find non-empty queues. 
This command will list all queues in the decreasing order of message count.

Now these DLQ tasks can either be purged (removed from the DLQ), or merged (re-enqueued to the original queue which will
cause them to be retried).

## Resolution

### Deleting Tasks
To purge a message, execute the command `tdbg dlq purge --dlq-type {type} --last-message-id {message_id}`. 
Note that this command will purge all messages with an ID less than or equal to the specified `message_id`. 
The output of this command will have a job token which can be used to manage the purge job.
Before executing this command, you can list the messages in the queue using the command mentioned in step 6 above to make sure more messages are not purged by mistake.

### Retrying Tasks
To merge a message, execute the command `tdbg dlq merge --dlq-type {type} --last-message-id {message_id}`.
This command will merge all messages with an ID less than or equal to `message_id` back into the original queue for reprocessing.
The output of this command will have a job token that can be used to manage the merge job.

Once merge or purge command is executed, it will create a DLQ job which will process the DLQ messages. 
You can get the status of this job using the command `tdbg dlq job describe --job-token {job-token}`. 
The value of job-token will be printed in the output of merge and purge commands.
The output of the describe command will have details like the last processed message ID, number of messages processed, etc.

### Cancelling Jobs
If you want to cancel a specific DLQ job, you can execute the command `tdbg dlq job cancel --job-token {job-token} --reason {reason}`.
