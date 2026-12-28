# Inspect and back up watch workouts

**To free space on a Forerunner 955, keep the saved workout in Connect.** `garmin workouts delete` deletes the Connect workout and leaves the watch copy in place. Completed activities are separate. Leave `GARMIN/Activity` alone.

## Remove one copy on the watch

First confirm that Connect has the exact version you want to keep. On the 955, press **START**, choose the sport and open **Menu → Training → Workouts**. Select the workout and press **DOWN** to check its steps. If you're sure, press **START**, look below **Do Workout** for **Delete** and confirm only that copy. Stop if the option is missing or the version is uncertain. Menus vary by firmware. See the [955 manual](https://www8.garmin.com/manuals/webhelp/GUID-9D99A9D4-467A-4F1A-A0EA-023184FEA3DD/EN-GB/GUID-71017882-35BA-457C-9F94-E4BE2C882E48.html) and [reports from 955 owners](https://forums.garmin.com/sports-fitness/running-multisport/f/forerunner-955-series/315688/how-can-i-delete-a-running-workout-from-the-watch/1530913).

## Inspect over USB

The 2.5 USB interface is experimental and read-only in public release builds. Use it to inspect and back up workouts, compare selected Connect workouts, preview one selection or reconcile a pending test journal. Use the watch menu to remove a copy and Connect to recover a missing workout. Check `garmin --version` for 2.5.0 or later.

| Task | USB cable | What changes |
| --- | --- | --- |
| Discover the watch, list workouts or compare with Connect | Required | Nothing on the watch |
| Back up workouts | Required | A private folder on your computer |
| Verify an existing backup | No | Nothing |
| Manage the keep list | No | Local protection settings |
| Preview a removal or restore | Required | Nothing on the watch |
| Reconcile a pending test | Required for an outstanding transfer | Local journal after verification |
| Delete one workout from the watch menu | No | Only the selected watch copy |
| Send a saved workout using [wireless delivery](workout-delivery.md) | No | A Connect request for the next sync |

Live scans require 64-bit macOS or Linux and libmtp 1.1.21 or newer (ABI 9). On macOS, use `brew install libmtp`. On Linux, check that `libmtp.so.9` is available. You can use Connect and verify an archive without this library. Use a USB data cable, select **System → USB Mode → MTP** on the 955 and quit Garmin Express, its helper and other MTP clients. Keep the cable connected until each command finishes.

```sh
garmin watch devices
```

Set `USB_SERIAL` to the serial printed for your watch. A Connect device ID won't work. A charging indicator can appear while data transfer works. If discovery fails, reseat the connector at the watch first. On a Mac, check **System Information → USB**. [Finder can omit MTP devices](https://support.garmin.com/en-CA/?faq=zUa4z1zKNn39o6JiqZDHNA&tab=topics). If the watch is missing from USB, try another data cable or port. If it appears there but the CLI cannot see it, check USB permissions and competing apps.

Wait for the command to exit before unplugging an unmounted MTP device. Stop if the serial or storage is ambiguous, the firmware hides the workouts folder or the scan fails. An incomplete scan cannot establish what's missing.

```sh
garmin watch workouts list --device "$USB_SERIAL"
```

The scan covers FIT files under `GARMIN/Workouts`. Check the sport, name and step count. The item key changes if the device, storage, path or file contents change. Protection is unknown for every item.

Read-only discovery, listing, comparison and backup have succeeded on a Forerunner 955 Solar, including the `Guided` subfolder. On supported Unix hosts the CLI redirects libmtp diagnostics to stderr so live `--json` results stay on stdout. Keep those streams separate when parsing JSON. Offline `verify --json` still works without libmtp.

## Keep a private backup

```sh
garmin watch workouts backup --device "$USB_SERIAL" --output "$HOME/watch-backups"
```

Without `--output`, the default Mac parent is `~/Library/Application Support/garmin/watch-backups/`. Keep the backup private. The manifest contains the device serial, original paths and workout metadata. On Unix, new snapshot folders use mode 0700 and files use 0600. Avoid symlinked locations.

Each backup creates a new directory under the chosen parent and verifies the original bytes against a manifest. Even unsupported FIT files are preserved. Set `BACKUP_DIR` to the exact directory printed on success. You can check it again offline without the watch.

```sh
garmin watch workouts verify "$BACKUP_DIR"
```

Verification checks the saved snapshot only. It recomputes SHA-256 hashes and FIT metadata. An unreadable FIT can have intact bytes. Do not rely on it for restoration. If you see only `manifest.partial`, the backup did not finish. If interrupted or verification fails, preserve the files and make a fresh backup before relying on it.

## Compare selected Connect workouts

With internet access and the intended Connect profile, supply one or more saved workout IDs as separate arguments. Set the variables below to the IDs you want to check.

```sh
garmin watch workouts diff --device "$USB_SERIAL" "$WORKOUT_ID" "$SECOND_WORKOUT_ID"
```

This compares a fresh scan with downloads for **only those IDs**. An identical FIT means a unique byte match within the comparison. Similar instructions or duplicates can be ambiguous. A missing match says nothing about the rest of your library. No result establishes ownership or authorizes removal.

## Recover a missing workout

Check the sport list, calendar and pending transfers first. If the copy is missing, no transfer or import is pending and the current Connect version is acceptable, follow [workout delivery](workout-delivery.md) to send it once. Let the phone sync normally and verify the steps on the watch. If you need a different version or the transfer state is unclear, stop and retain the backup.

## Protect Connect workouts locally

For a supported 955 Solar registration, use the signed-in Connect profile and matching domain. The local keep list is scoped to the account, domain, CLI profile and watch registration. Review favourites on the watch and collect their saved Connect IDs before initializing the list once. Supply all those IDs as separate arguments. Run `init` without IDs only after confirming there are no favourites.

```sh
garmin watch workouts keep --device "$USB_SERIAL" init "$FAVOURITE_ID"
garmin watch workouts keep --device "$USB_SERIAL" list
garmin watch workouts keep --device "$USB_SERIAL" add "$ANOTHER_ID"
garmin watch workouts keep --device "$USB_SERIAL" remove "$ANOTHER_ID"
```

Type `initialize SERIAL` or `unprotect ID` at the corresponding prompt, substituting the displayed value. These commands leave the watch and Connect workouts intact. A missing or unreadable keep list blocks pruning. Protection follows the saved Connect ID even if the watch file is renamed.

## Preview one workout

Use a complete USB scan, the intended signed-in `garmin.com` profile with an unexpired session, and the same watch and storage throughout. The CLI checks the unit ID, model and firmware in `GarminDevice.xml` against the USB serial and Connect registration. A guided FIT can disappear after normal sync. When present its unit ID must also agree. For prune, set `ITEM_KEY` to the full key from a fresh list. For restore, copy it from offline verification of a backup for the same watch and storage. Restore requires the selected workout to be absent.

```sh
garmin watch workouts prune --device "$USB_SERIAL" --key "$ITEM_KEY" --dry-run
garmin watch workouts restore "$BACKUP_DIR" --device "$USB_SERIAL" --key "$ITEM_KEY" --dry-run
```

Preview is the default. Read the result even if the command exits successfully. It can report blockers such as a keep entry on prune, a favourite, a pending transfer, plan or schedule data, or occupied staging. Calendar checks cover the current local month and the next two months. Public release builds and ordinary workouts always remain blocked for USB changes. The CLI can also reject a stale key, unreadable or ambiguous watch files, duplicate matches or a selection outside the top level of `GARMIN/Workouts`. Stop on any blocker or error.

## Reconcile a pending test

```sh
garmin watch workouts reconcile --device "$USB_SERIAL"
```

Reconciliation needs no Connect login. It checks the verified backup against the local journal, then checks the same watch and storage. It closes the pending entry only if staging is empty, the removal or import is confirmed and the paths and hashes of every unrelated workout still match. It performs no USB writes. After a successful staging command, disconnect, let the watch import the file and reconnect before reconciling.

If an operation is interrupted or the result is uncertain, preserve the backup, the local `watch-journal` directory and any staged files. Reconcile before another transfer. If it reports occupied staging, a partial or invalid journal, or an unresolved outcome, stop. Keep the evidence and avoid retrying, retransmitting or manually clearing files or journal entries.

## Physical qualification on a disposable workout

From the repository root, build both debug binaries with `cargo build --locked`. Use `target/debug/garmin` for the qualification steps, including the scans and backups above.

One development run on Apple Silicon with libmtp 1.1.23 verified a full import and removal. The reimported FIT matched byte for byte. All 11 unrelated named workouts were unchanged. Hardware interruption recovery remains unverified. This test is confined to a debug build with debug assertions, a Forerunner 955 Solar on firmware 29.52 and one fresh disposable workout. Record the firmware, host OS and libmtp version. Check that discovery and complete scans agree after reconnecting. Use the same `garmin.com` profile and watch registration throughout. Supply the approved saved ID with `--test-id`. Disconnecting during a preview invalidates the selection. Run the write steps interactively without `--json`. Keep other MTP clients closed and pause sync after delivering the test copy.

1. Choose a unique `TEST_SUFFIX` of 4–12 ASCII letters or digits. Create a new personal workout with the exact name and description below. Complete the test within 24 hours of creation and leave the saved workout unedited. Keep it unscheduled, out of favourites and out of any plan. Initialize the keep list after reviewing favourites and verify that it does not contain this test ID.

   ```sh
   target/debug/garmin workouts create --name "CLI Test $TEST_SUFFIX" \
     --description "Disposable USB verification $TEST_SUFFIX" --steps "wu 5m"
   ```

2. Set `WORKOUT_ID` to the saved test ID and `CONNECT_DEVICE_ID` to the registration ID from `devices list`. Preview the delivery, then queue it once. Let the phone sync and verify the sport and steps on the watch. Confirm that the test request has cleared before continuing.

   ```sh
   target/debug/garmin workouts send --device "$CONNECT_DEVICE_ID" --dry-run "$WORKOUT_ID"
   target/debug/garmin workouts send --device "$CONNECT_DEVICE_ID" "$WORKOUT_ID"
   target/debug/garmin workouts pending --device "$CONNECT_DEVICE_ID"
   ```

3. List and back up the watch as shown above. Verify the snapshot, set `BACKUP_DIR` to its exact directory and record the full key of the test copy as `ITEM_KEY`. It must be a unique direct workout file with the same ID and exact FIT bytes as the current Connect download, including any description records. Record the other workouts and check the activity history on the watch for comparison.

4. Remove only the test copy using the watch menu. Reconnect, scan and verify that the copy is absent. Run the restore preview with the disposable attestation. Continue only if it reports no blockers. The second command rechecks the selection and prompts for `restore ID on SERIAL`. Type the exact prompt value only after checking the ID and serial. Confirmation and post-confirmation checks have a 120-second window.

   ```sh
   target/debug/garmin watch workouts restore "$BACKUP_DIR" --device "$USB_SERIAL" --key "$ITEM_KEY" --dry-run --disposable --test-id "$WORKOUT_ID"
   target/debug/garmin watch workouts restore "$BACKUP_DIR" --device "$USB_SERIAL" --key "$ITEM_KEY" --apply --disposable --test-id "$WORKOUT_ID"
   ```

5. After verified staging, disconnect and wait for the watch to import from `GARMIN/NewFiles`. Check the restored sport and steps on the watch, reconnect and run `reconcile` as shown above. Verify that a fresh list shows exactly one matching copy and that other workouts and activity history still match. If import or reconciliation fails, follow the pending-test recovery procedure above.

6. Set `ITEM_KEY` to the full key for the imported copy from that fresh list. Run the prune preview with the attestation. Continue only if it reports no blockers. The second command creates and verifies a fresh snapshot before prompting for `remove ID on SERIAL`. Record the backup directory it prints and check the exact ID and serial before confirming within the same 120-second window.

   ```sh
   target/debug/garmin watch workouts prune --device "$USB_SERIAL" --key "$ITEM_KEY" --dry-run --disposable --test-id "$WORKOUT_ID"
   target/debug/garmin watch workouts prune --device "$USB_SERIAL" --key "$ITEM_KEY" --apply --disposable --test-id "$WORKOUT_ID"
   ```

7. Rescan and check the watch to confirm that only the test copy disappeared. Check activity history and verify the saved workout still exists in Connect. Only one verified restore followed by one removal is allowed for this test. The journal rejects attempts to repeat or reverse that sequence. After verification, delete only the disposable Connect template if cleanup was requested. Preserve the journal and backup if a transfer is interrupted and use reconciliation to assess the outcome.

If the command reports changed state or an expired preview before a journal is created, recheck the account and watch, then start with a fresh preview. If any USB outcome is uncertain, use reconciliation before another attempt. Use the read-only commands, watch menu and normal Connect delivery for public-release use.
