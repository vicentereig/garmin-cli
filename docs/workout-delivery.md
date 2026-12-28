# Send saved workouts to a watch

Use `workouts send` to queue a workout for the next Garmin sync without picking a date or connecting a USB cable. Use `workouts schedule` when you want a calendar entry.

**Requires Garmin CLI 2.4.0 or later.** Check `garmin --version` and `garmin workouts --help` for `send`. Both `garmin` and `garmin-cli` use the same syntax.

To see which files are already on a connected watch, follow the [USB inspection and backup guide](watch-workouts.md) for version 2.5.0 or later. An empty delivery queue does not confirm installation.

A live test with one disposable running workout on garmin.com confirmed preview, queueing, pending discovery, cancellation, scheduling and unscheduling. We verified that the saved workout remained after unscheduling, then removed the test workout. A second disposable workout reached a Forerunner 955 Solar after a normal phone sync. Its installed FIT matched the Connect download byte for byte. The [unofficial API reference](garmin-workout-api.openapi.yaml) describes the contracts the CLI expects.

| State | Where to check | What changes it |
| --- | --- | --- |
| Saved | `workouts list` and `workouts get` | `create` saves a Connect template. `delete` removes the template and leaves the watch copy in place. |
| Scheduled | `workouts scheduled` | `schedule` adds a date. `unschedule` removes one occurrence and keeps the template. |
| Queued | `workouts pending` | `send` requests a transfer. `cancel` withdraws one pending message. Sync can consume it first. |
| Present | The watch's workout list for the sport | Check after sync. Manage local copies on the watch. |

## Choose an account and device

Sign in privately in your terminal if needed. Keep the same profile and region throughout. These commands use the default profile and international region. For another account, add `--profile work` before the command or set `GARMIN_PROFILE`. For mainland China use `--domain garmin.cn` when signing in. The CLI remembers the profile's region. Queue writes and unscheduling require `garmin.com`. Never switch regions to reuse an ID.

```sh
garmin auth login
garmin auth status
garmin devices list
garmin workouts list
```

Replace uppercase IDs below with positive numbers from your own listings. Choose **Device ID (--device)** for the intended registration. Check model and last sync if names repeat. Stop if unsure. A serial number or activity history ID won't select the registration reliably. Look for `FIT=yes` and confirm the workout sport appears under `sports`. Check every segment of a multisport workout. Use `garmin workouts list --start 50` for the next page.

## Preview and send

Check the syntax with `garmin workouts send --help`.

```text
Usage: garmin workouts send [OPTIONS] --device <DEVICE> <WORKOUT_ID>...
```

```sh
garmin workouts get WORKOUT_ID
garmin workouts pending --device DEVICE_ID
garmin workouts send --device DEVICE_ID WORKOUT_ID SECOND_WORKOUT_ID --dry-run
```

Omit the second workout ID for one workout. Preview reads the saved workouts and queue without sending. Resolve any unsupported sport or step limit first. Choose a compatible device or simplify the workout. If validation fails, the batch sends nothing.

When ready, remove `--dry-run`. **Send writes immediately without a prompt.**

```sh
garmin workouts send --device DEVICE_ID WORKOUT_ID SECOND_WORKOUT_ID
garmin workouts pending --device DEVICE_ID
```

Repeated IDs share one result. Each new workout gets a separate request. A pending match on this device counts as success without another send. Once a message leaves the queue, the CLI cannot detect an installed duplicate.

## Sync and check the watch

Keep the paired watch near the phone with Bluetooth on. Open Garmin Connect and start a device sync or wait for its next automatic sync. Alternatively, connect the watch to a computer and sync with Garmin Express. Wait for sync to finish. `garmin sync run` downloads Connect data to local storage and cannot trigger a watch sync.

On a Forerunner 955, press **START**, choose the matching activity, hold **UP** and look under **Training → Workouts**. Menu labels vary by firmware. Open the workout and check its steps. If space is short, first verify the saved copy with `garmin workouts get WORKOUT_ID`. Select an unwanted local workout and choose **Delete** if offered. Confirm only the intended copy. If the option is missing, check the instructions for your firmware. Never use `workouts delete` to free watch space.

## Cancel a pending transfer

List pending messages again. Match the device and workout, then use the **message ID**.

```sh
garmin workouts cancel --device DEVICE_ID MESSAGE_ID
garmin workouts pending --device DEVICE_ID
```

Check the prompt before approving. The CLI rechecks the message and refuses grouped or ambiguous transfers. If sync wins the race or cancellation is uncertain, check the watch. Even a confirmed cancellation cannot remove an installed copy.

## Manage calendar dates

Use local calendar dates in YYYY-MM-DD format. Both endpoints of the range are included. Pick a date and check for an existing occurrence before adding one.

```sh
garmin workouts scheduled --from FROM_DATE --to TO_DATE
garmin workouts schedule WORKOUT_ID DATE
garmin workouts scheduled --from FROM_DATE --to TO_DATE
```

For removal, match the date, sport and workout. Use the **schedule ID** for just that occurrence. Protected, plan-managed, recurring or ambiguous entries may appear in the list but cannot be removed this way.

```sh
garmin workouts unschedule SCHEDULE_ID
garmin workouts scheduled --from FROM_DATE --to TO_DATE
garmin workouts get WORKOUT_ID
```

Confirm the intended occurrence disappeared and other dates and the saved workout remain. If verification fails, inspect Connect before taking further action. Both `cancel` and `unschedule` require an interactive prompt or explicit `--yes` for one verified ID. Neither verifies watch storage.

## Recover from failure

- **Partial batch.** Read every result. Keep `queued`, `pending` and `already_queued` out of retries. After correcting the cause, check the queue and preview only `failed` and `skipped` items. Preview reports `would_send` for new requests.
- **Unknown or delayed.** After an ambiguous send the CLI checks pending messages once without replaying the write. An empty queue proves neither success nor failure. If still pending, wait for sync. Otherwise finish a sync, check the sport and free space on the watch, then check pending again. Only consider a fresh send if you can rule out a duplicate. Never automatically retry an uncertain write.
- **Incomplete queue.** Stop and refresh the listing later. A partial response cannot establish which transfers are safe to send or cancel.
- **Expired login or rate limit.** For HTTP 401, sign in again with the same profile and region and rediscover IDs. For HTTP 429, stop requests and wait for the service's retry interval before checking state again.

For scripts, `scheduled --json` returns an array with dates, schedule IDs, workout IDs and status. `unschedule --json` reports `removed` or `aborted` on success. A scheduled row may still fail the ownership and editability checks.

The commands `pending`, `send` and `cancel` accept `--json`. All three identify the target with `deviceId` and report `unknown` in `delivery`. Pending includes `complete` and `messages` with `messageId`, `workoutId`, `deviceId` and `name`. Send includes `dryRun` and one entry per input in `results` with `workoutId`, `status`, nullable `messageId` and nullable `detail`. Successful cancellation reports `messageId` and status `cancelled`. Check exit status even when JSON is present. Command errors exit 1, including partial or uncertain sends. Argument parsing errors exit 2. Exit 0 can include a preview, a duplicate or declining an unschedule prompt. Early errors may produce no JSON.
