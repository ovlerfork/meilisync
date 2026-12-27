# ChangeLog

## Unreleased

- Skip updates that touch none of the configured `fields`.
- Send the inserts and updates of a flush as one request.
- Save the position only after the tasks of the events it covers have succeeded. Events of a failed flush are kept and
  sent again in order; before, they were lost.
- Report a document replaced in MongoDB to plugins as `overwrite` instead of `create`.
- Call `pre_event` when an event is read instead of when it is sent.
