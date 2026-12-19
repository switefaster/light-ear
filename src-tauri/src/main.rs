#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod taskbar;
mod vote_notifications;

use std::{
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::Duration,
};

use libp2p::Multiaddr;
use light_ear::{
    backend::{self, BackendConfig},
    core::{FrontendEvent, NetworkCommand},
};
use light_ear::{
    desktop_log::{DesktopLog, Record},
    diagnostics::Event,
};
use serde::{Deserialize, Serialize};
use tauri::{AppHandle, Emitter, Manager, State, WindowEvent};
use tauri_plugin_clipboard_manager::ClipboardExt;
use tauri_plugin_dialog::DialogExt;
use tauri_plugin_updater::{Error as UpdaterError, Update, UpdaterExt};
use tokio::sync::{Mutex, mpsc};

#[derive(Default)]
struct BackendState {
    voice: light_ear::voice::Voice,
    commands: Mutex<Option<mpsc::Sender<NetworkCommand>>>,
    output_test: Mutex<()>,
    closing: AtomicBool,
    stopped: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

#[derive(Default)]
struct UpdaterState {
    startup: Mutex<StartupUpdate>,
    installing: AtomicBool,
}

#[derive(Default)]
enum StartupUpdate {
    #[default]
    Unchecked,
    Ready,
    Required(Box<Update>),
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DesktopConfig {
    name: String,
    topic: String,
    listen: Vec<String>,
    peer: Vec<String>,
    relay: Vec<String>,
    no_mdns: bool,
    #[serde(default)]
    output_device: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct UpdateInfo {
    version: String,
    current_version: String,
    date: Option<String>,
    body: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct UpdaterEvent {
    event: &'static str,
    version: Option<String>,
    downloaded: Option<u64>,
    content_length: Option<u64>,
    message: Option<String>,
}

impl UpdateInfo {
    fn from_update(update: &Update) -> Self {
        Self {
            version: update.version.clone(),
            current_version: update.current_version.clone(),
            date: update.date.map(|date| date.to_string()),
            body: update.body.clone(),
        }
    }
}

impl UpdaterEvent {
    fn started(version: String) -> Self {
        Self {
            event: "started",
            version: Some(version),
            downloaded: None,
            content_length: None,
            message: None,
        }
    }

    fn progress(version: String, downloaded: u64, content_length: Option<u64>) -> Self {
        Self {
            event: "progress",
            version: Some(version),
            downloaded: Some(downloaded),
            content_length,
            message: None,
        }
    }

    fn finished(version: String) -> Self {
        Self {
            event: "finished",
            version: Some(version),
            downloaded: None,
            content_length: None,
            message: None,
        }
    }

    fn installed(version: String) -> Self {
        Self {
            event: "installed",
            version: Some(version),
            downloaded: None,
            content_length: None,
            message: None,
        }
    }

    fn failed(message: String) -> Self {
        Self {
            event: "failed",
            version: None,
            downloaded: None,
            content_length: None,
            message: Some(message),
        }
    }
}

#[tauri::command]
async fn start_backend(
    app: AppHandle,
    state: State<'_, BackendState>,
    updater: State<'_, UpdaterState>,
    config: DesktopConfig,
) -> Result<(), String> {
    if !tauri::is_dev() && !matches!(*updater.startup.lock().await, StartupUpdate::Ready) {
        return Err("complete the desktop update check before connecting".into());
    }
    let name = connection_display_name(&config.name)?;
    let mut commands = state.commands.lock().await;
    if commands.is_some() {
        return Ok(());
    }

    let backend_config = BackendConfig {
        name: name.to_owned(),
        topic: config.topic,
        listen: parse_multiaddrs(config.listen)?,
        peer: parse_multiaddrs(config.peer)?,
        relay: parse_multiaddrs(config.relay)?,
        no_mdns: config.no_mdns,
    };
    let window = app
        .get_webview_window("main")
        .ok_or_else(|| "main window unavailable".to_string())?
        .as_ref()
        .window();

    let (command_tx, command_rx) = mpsc::channel(64);
    command_tx
        .try_send(NetworkCommand::AttachVoice(state.voice.clone()))
        .map_err(|_| "Voice controls could not be connected.")?;
    let (event_tx, mut event_rx) = mpsc::channel(256);
    let (stopped, finished) = tokio::sync::oneshot::channel();
    *state.stopped.lock().await = Some(finished);
    *commands = Some(command_tx);

    thread::spawn(move || {
        let runtime = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(err) => {
                record(&app, Event::error("system.runtime_failed","The network runtime could not start. Restart the application to reconnect.").cause(&err));
                let _ = app.emit("backend-error", format!("failed to start runtime: {err}"));
                return;
            }
        };
        let local = tokio::task::LocalSet::new();
        local.block_on(&runtime, async move {
            let event_app = app.clone();
            let forward_events = tokio::task::spawn_local(async move {
                let mut taskbar = taskbar::Taskbar::default();
                let mut notifications = vote_notifications::VoteNotifications::default();
                while let Some(event) = event_rx.recv().await {
                    if let FrontendEvent::Log(entry) = event {
                        record(&event_app, entry);
                        continue;
                    }
                    taskbar.observe(&window, &event);
                    if let FrontendEvent::Vote(Some(vote)) = &event {
                        notifications.observe(&event_app, vote);
                    }
                    if !matches!(event, FrontendEvent::IncomingChat) {
                        let _ = event_app.emit("backend-event", event);
                    }
                }
                taskbar.clear(&window);
            });

            if let Err(err) = backend::run_network_with_device(
                backend_config,
                command_rx,
                event_tx,
                config.output_device,
            )
            .await
            {
                record(
                    &app,
                    Event::error(
                        "network.stopped",
                        "The network stopped unexpectedly. Restart the application to reconnect.",
                    )
                    .cause(format!("{err:#}")),
                );
                let _ = app.emit("backend-error", format!("{err:#}"));
            }
            let _ = forward_events.await;
        });
        let _ = stopped.send(());
    });

    Ok(())
}

#[tauri::command]
async fn join_room(state: State<'_, BackendState>, topic: String) -> Result<(), String> {
    send_command(&state, NetworkCommand::JoinRoom(topic)).await
}
#[tauri::command]
async fn leave_room(state: State<'_, BackendState>) -> Result<(), String> {
    send_command(&state, NetworkCommand::LeaveRoom).await
}

#[tauri::command]
async fn send_chat(state: State<'_, BackendState>, text: String) -> Result<(), String> {
    send_command(&state, NetworkCommand::Chat(text)).await
}

#[tauri::command]
async fn enqueue_local_audio(
    app: AppHandle,
    state: State<'_, BackendState>,
    room: String,
    id: String,
) -> Result<(), String> {
    let file = tauri::async_runtime::spawn_blocking(move || {
        app.dialog()
            .file()
            .set_title("Add local audio")
            .blocking_pick_file()
    })
    .await
    .map_err(|e| e.to_string())?;
    if let Some(file) = file {
        send_command(
            &state,
            NetworkCommand::EnqueueLocal {
                path: file.into_path().map_err(|e| e.to_string())?,
                room,
                id,
            },
        )
        .await?;
    }
    Ok(())
}
#[tauri::command]
async fn cancel_audio_import(state: State<'_, BackendState>, id: String) -> Result<(), String> {
    send_command(&state, NetworkCommand::CancelImport(id)).await
}
#[tauri::command]
async fn set_media_upload_limit(state: State<'_, BackendState>, kib: usize) -> Result<(), String> {
    send_command(&state, NetworkCommand::MediaUploadLimit(kib)).await
}
#[tauri::command]
async fn enqueue_online(
    state: State<'_, BackendState>,
    room: String,
    input: String,
) -> Result<light_ear::core::QueueReply, String> {
    let (reply, result) = tokio::sync::oneshot::channel();
    send_command(&state, NetworkCommand::EnqueueOnline { room, input, reply }).await?;
    tokio::time::timeout(Duration::from_secs(60), result)
        .await
        .map_err(|_| "Song lookup timed out. Try again.".to_string())?
        .map_err(|_| "Song lookup was canceled.".to_string())?
}

#[tauri::command]
async fn enqueue_bilibili(
    state: State<'_, BackendState>,
    bvid: String,
    part: Option<usize>,
    position: Option<usize>,
) -> Result<(), String> {
    send_command(
        &state,
        NetworkCommand::EnqueueBilibili {
            bvid,
            part: part.unwrap_or(1),
            position,
        },
    )
    .await
}

#[tauri::command]
async fn enqueue_netease(state: State<'_, BackendState>, song: String) -> Result<(), String> {
    send_command(&state, NetworkCommand::EnqueueNetease { song }).await
}

#[tauri::command]
async fn read_clipboard_text(app: AppHandle) -> Result<String, String> {
    tauri::async_runtime::spawn_blocking(move || app.clipboard().read_text())
        .await
        .map_err(|err| format!("clipboard read task failed: {err}"))?
        .map_err(|err| format!("failed to read clipboard: {err}"))
}

#[tauri::command]
async fn show_queue(state: State<'_, BackendState>) -> Result<(), String> {
    send_command(&state, NetworkCommand::ShowQueue).await
}

#[tauri::command]
async fn pause(state: State<'_, BackendState>) -> Result<(), String> {
    send_command(&state, NetworkCommand::Pause).await
}

#[tauri::command]
async fn resume(state: State<'_, BackendState>) -> Result<(), String> {
    send_command(&state, NetworkCommand::Resume).await
}

#[tauri::command]
async fn seek(state: State<'_, BackendState>, seconds: u64) -> Result<(), String> {
    send_command(&state, NetworkCommand::Seek(seconds.saturating_mul(1000))).await
}

#[tauri::command]
async fn set_volume(state: State<'_, BackendState>, percent: u8) -> Result<(), String> {
    send_command(&state, NetworkCommand::SetVolume(percent)).await
}

#[tauri::command]
async fn list_input_devices() -> Result<Vec<light_ear::player::OutputDevice>, String> {
    tauri::async_runtime::spawn_blocking(light_ear::voice::list_input_devices)
        .await
        .ok()
        .and_then(Result::ok)
        .ok_or_else(|| "Cannot list microphones. Check your system audio settings.".to_owned())
}

#[tauri::command]
fn voice_status(state: State<'_, BackendState>) -> light_ear::voice::View {
    state.voice.view()
}

#[tauri::command]
fn voice_control(
    window: tauri::WebviewWindow,
    state: State<'_, BackendState>,
    action: light_ear::voice::Command,
) -> Result<light_ear::voice::View, String> {
    use light_ear::voice::Command;
    if matches!(action, Command::Activate { .. } | Command::Test)
        && (state.closing.load(Ordering::Acquire) || !window.is_focused().unwrap_or(false))
    {
        return Err("Focus light-ear to start the microphone.".into());
    }
    state.voice.control(action)
}

#[tauri::command]
async fn list_output_devices(
    app: AppHandle,
) -> Result<Vec<light_ear::player::OutputDevice>, String> {
    let result = tauri::async_runtime::spawn_blocking(light_ear::player::list_output_devices)
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| format!("{e:#}"));
    if let Err(e) = &result {
        record(&app,Event::warn("output.enumeration_failed","Could not list local audio outputs. Refresh the list or check the system sound settings.").cause(e));
    }
    result
}

#[tauri::command]
async fn test_output_device(
    app: AppHandle,
    state: State<'_, BackendState>,
    device: Option<String>,
) -> Result<(), String> {
    let _guard = state
        .output_test
        .try_lock()
        .map_err(|_| "A sound test is already playing.")?;
    let commands = state.commands.lock().await.clone();
    let active = if let Some(commands) = commands {
        let (tx, rx) = tokio::sync::oneshot::channel();
        commands
            .send(NetworkCommand::OutputMixerForTest(tx))
            .await
            .map_err(|_| "The audio backend has stopped.")?;
        rx.await.map_err(|_| "The audio backend has stopped.")?
    } else {
        None
    };
    let result = tauri::async_runtime::spawn_blocking(move || {
        light_ear::player::test_output_device(device.as_deref(), active)
    })
    .await
    .map_err(|_| "Could not start the sound test.")?;
    result.map_err(|err| {
        let message =
            "Could not play the test sound. Refresh the device list or select another output.";
        record(&app, Event::warn("output.test_failed", message).cause(err));
        message.to_string()
    })
}

#[tauri::command]
async fn set_output_device(
    state: State<'_, BackendState>,
    device: Option<String>,
) -> Result<(), String> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    send_command(&state, NetworkCommand::SetOutputDevice(device, tx)).await?;
    rx.await.map_err(|_| "audio backend stopped".to_owned())?
}

#[tauri::command]
async fn skip(state: State<'_, BackendState>) -> Result<(), String> {
    send_command(&state, NetworkCommand::Skip).await
}

#[tauri::command]
async fn remove_queue_item(
    state: State<'_, BackendState>,
    index: usize,
    item_id: Option<String>,
) -> Result<(), String> {
    send_command(&state, NetworkCommand::RemoveQueueItem { index, item_id }).await
}

#[tauri::command]
async fn move_queue_item(
    state: State<'_, BackendState>,
    from: usize,
    to: usize,
) -> Result<(), String> {
    send_command(&state, NetworkCommand::MoveQueueItem { from, to }).await
}

#[tauri::command]
async fn vote(state: State<'_, BackendState>, approve: bool) -> Result<(), String> {
    send_command(&state, NetworkCommand::Vote(approve)).await
}

#[tauri::command]
async fn export_status_logs(app: AppHandle) -> Result<Option<String>, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let logger = app.state::<DesktopLog>();
        let filename = format!("light-ear-{}.jsonl", &logger.launch_id[..12]);
        let mut dialog = app
            .dialog()
            .file()
            .set_title("Export light-ear log")
            .add_filter("JSON Lines", &["jsonl"])
            .set_file_name(filename);
        if let Ok(directory) = app
            .path()
            .download_dir()
            .or_else(|_| app.path().app_data_dir())
        {
            dialog = dialog.set_directory(directory);
        }

        let Some(path) = dialog.blocking_save_file() else {
            return Ok(None);
        };
        let path = path
            .into_path()
            .map_err(|err| format!("unsupported log export path: {err}"))?;
        let path = normalize_log_export_path(path);
        logger
            .export(path.clone())
            .map_err(|e| format!("Could not export this launch. {e}"))?;
        Ok(Some(path.display().to_string()))
    })
    .await
    .map_err(|e| e.to_string())?
}

fn record(app: &AppHandle, event: Event) {
    // Feedback follows the live action, even when the journal coalesces repeated failures.
    if let Some(feedback) = event.live_feedback() {
        let _ = app.emit("backend-event", FrontendEvent::Log(feedback));
    }
    app.state::<DesktopLog>().record(event);
}

#[tauri::command]
async fn launch_logs(app: AppHandle) -> Result<Vec<Record>, String> {
    tauri::async_runtime::spawn_blocking(move || {
        app.state::<DesktopLog>()
            .snapshot()
            .map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
async fn open_track_source(track_id: String) -> Result<(), String> {
    let url = light_ear::core::track_source_url(&track_id)
        .ok_or("This track has no public source page.")?;
    tauri::async_runtime::spawn_blocking(move || {
        tauri_plugin_opener::open_url(url, None::<&str>).map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
async fn open_log_folder(app: AppHandle) -> Result<(), String> {
    let dir = app.state::<DesktopLog>().directory.clone();
    tauri::async_runtime::spawn_blocking(move || {
        fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        tauri_plugin_opener::open_path(dir, None::<&str>).map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum InterfaceIssue {
    CommandFailed,
    ProfileUnsaved,
}
#[tauri::command]
fn report_interface_issue(app: AppHandle, issue: InterfaceIssue, command: Option<String>) {
    let event = match issue {
        InterfaceIssue::CommandFailed => match command.as_deref() {
            Some("start_backend") => Event::error(
                "network.start_failed",
                "Peer discovery could not start. Check the connection settings and retry.",
            ),
            Some("join_room" | "leave_room") => Event::warn(
                "network.room_change_failed",
                "The room change could not be applied. Check the network connection.",
            ),
            Some(
                "enqueue_bilibili"
                | "enqueue_netease"
                | "enqueue_local_audio"
                | "remove_queue_item"
                | "move_queue_item",
            ) => Event::warn(
                "queue.command_failed",
                "The queue change could not be submitted to the room.",
            ),
            Some("vote") => Event::warn("vote.submit_failed", "The ballot could not be submitted."),
            Some("pause" | "resume" | "seek" | "skip") => Event::warn(
                "playback.command_failed",
                "The playback request could not be submitted.",
            ),
            Some("send_chat") => Event::warn(
                "network.chat_command_failed",
                "The message could not be submitted for delivery.",
            ),
            Some("set_media_upload_limit") => Event::warn(
                "media.limit_failed",
                "The upload limit could not be applied.",
            ),
            Some("open_track_source") => Event::warn(
                "playback.source_open_failed",
                "Could not open the track page. Check your default browser settings.",
            ),
            _ => Event::warn(
                "system.command_failed",
                "The requested control could not be applied. Check the connection and try again.",
            ),
        },
        InterfaceIssue::ProfileUnsaved => Event::warn(
            "system.profile_unsaved",
            "Connection settings could not be saved on this device.",
        ),
    };
    record(&app, event);
}

#[tauri::command]
async fn check_for_update(
    app: AppHandle,
    state: State<'_, UpdaterState>,
) -> Result<Option<UpdateInfo>, String> {
    let result = check_startup_update(app.clone(), state).await;
    if let Err(error) = &result {
        record(
            &app,
            Event::error(
                "update.check_failed",
                "The required update check failed. Reconnect and retry before joining a room.",
            )
            .cause(error),
        );
    }
    result
}
async fn check_startup_update(
    app: AppHandle,
    state: State<'_, UpdaterState>,
) -> Result<Option<UpdateInfo>, String> {
    let mut startup = state.startup.lock().await;
    match &*startup {
        StartupUpdate::Ready => return Ok(None),
        StartupUpdate::Required(update) => return Ok(Some(UpdateInfo::from_update(update))),
        StartupUpdate::Unchecked => {}
    }
    record(
        &app,
        Event::detail("update.check_started", "Checking for a desktop update."),
    );
    let marker = app
        .path()
        .app_local_data_dir()
        .map_err(|e| e.to_string())?
        .join(format!("update-required-{}", app.package_info().version));
    let updater = app
        .updater()
        .map_err(|err| format!("failed to initialize updater: {err}"))?;
    let check = tokio::time::timeout(Duration::from_secs(10), updater.check()).await;
    let failure = match check {
        Ok(Ok(Some(update))) => {
            fs::create_dir_all(marker.parent().expect("app data directory"))
                .and_then(|_| fs::write(&marker, &update.version))
                .map_err(|e| format!("could not save the required update: {e}"))?;
            let info = UpdateInfo::from_update(&update);
            record(
                &app,
                Event::info(
                    "update.required",
                    "A desktop update is required before connecting.",
                )
                .label("version", &info.version),
            );
            *startup = StartupUpdate::Required(Box::new(update));
            return Ok(Some(info));
        }
        Ok(Ok(None)) => {
            // An authoritative check can also withdraw a release.
            match fs::remove_file(marker) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.to_string()),
                _ => {}
            }
            record(
                &app,
                Event::detail(
                    "update.current",
                    "The installed desktop version is current.",
                ),
            );
            *startup = StartupUpdate::Ready;
            return Ok(None);
        }
        Err(_) => "update check timed out".to_string(),
        Ok(Err(
            e @ (UpdaterError::Reqwest(_)
            | UpdaterError::Network(_)
            | UpdaterError::ReleaseNotFound),
        )) => e.to_string(),
        Ok(Err(e)) => return Err(e.to_string()),
    };
    allow_offline_start(&marker, &failure)?;
    record(
        &app,
        Event::warn(
            "update.offline",
            "The update service is unavailable. Offline startup is available for this launch.",
        )
        .cause(failure),
    );
    *startup = StartupUpdate::Ready;
    Ok(None)
}

fn allow_offline_start(marker: &Path, cause: &str) -> Result<(), String> {
    match fs::read_to_string(marker) {
        Ok(version) => Err(format!(
            "Version {version} is required. Reconnect and retry. {cause}"
        )),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!("could not read required update: {e}")),
    }
}

#[tauri::command]
async fn install_update(app: AppHandle, state: State<'_, UpdaterState>) -> Result<(), String> {
    let update = match &*state.startup.lock().await {
        StartupUpdate::Required(update) => update.clone(),
        _ => return Err("check for a required update first".into()),
    };
    if state.installing.swap(true, Ordering::SeqCst) {
        return Err("update installation is already running".to_string());
    }

    let version = update.version.clone();
    record(
        &app,
        Event::info(
            "update.installing",
            "Downloading and installing the desktop update.",
        )
        .label("version", &version),
    );
    let _ = app.emit("updater-event", UpdaterEvent::started(version.clone()));

    let mut downloaded = 0_u64;
    let progress_app = app.clone();
    let progress_version = version.clone();
    let finished_app = app.clone();
    let finished_version = version.clone();

    let result = update
        .download_and_install(
            move |chunk_length, content_length| {
                downloaded = downloaded.saturating_add(chunk_length as u64);
                let _ = progress_app.emit(
                    "updater-event",
                    UpdaterEvent::progress(progress_version.clone(), downloaded, content_length),
                );
            },
            move || {
                record(
                    &finished_app,
                    Event::detail("update.downloaded", "The update download finished."),
                );
                let _ = finished_app.emit(
                    "updater-event",
                    UpdaterEvent::finished(finished_version.clone()),
                );
            },
        )
        .await;

    match result {
        Ok(()) => {
            record(
                &app,
                Event::info(
                    "update.installed",
                    "Update installed. Restarting light-ear.",
                )
                .label("version", &version),
            );
            app.state::<DesktopLog>().close();
            let _ = app.emit("updater-event", UpdaterEvent::installed(version));
            app.restart()
        }
        Err(err) => {
            state.installing.store(false, Ordering::SeqCst);
            record(
                &app,
                Event::error(
                    "update.install_failed",
                    "The update could not be installed. Retry installation to continue.",
                )
                .cause(&err),
            );
            let message = format!("failed to install update: {err}");
            let _ = app.emit("updater-event", UpdaterEvent::failed(message.clone()));
            Err(message)
        }
    }
}

#[tauri::command]
async fn shutdown_backend(app: AppHandle, state: State<'_, BackendState>) -> Result<(), String> {
    shutdown_backend_state(&app, state.inner()).await;
    Ok(())
}

async fn send_command(
    state: &State<'_, BackendState>,
    command: NetworkCommand,
) -> Result<(), String> {
    let commands = state.commands.lock().await;
    let sender = commands
        .as_ref()
        .ok_or_else(|| "backend is not running".to_string())?;
    sender
        .send(command)
        .await
        .map_err(|_| "backend command channel is closed".to_string())
}

async fn shutdown_backend_state(app: &AppHandle, state: &BackendState) {
    let mut commands = state.commands.lock().await;
    if let Some(sender) = commands.take() {
        let finished = state.stopped.lock().await.take();
        let stop = async {
            let _ = sender.send(NetworkCommand::Shutdown).await;
            if let Some(done) = finished {
                let _ = done.await;
            }
        };
        if tokio::time::timeout(Duration::from_secs(4), stop)
            .await
            .is_err()
        {
            record(
                app,
                Event::warn(
                    "network.shutdown_timeout",
                    "The network did not finish shutting down within four seconds.",
                ),
            );
        }
    }
}

fn parse_multiaddrs(values: Vec<String>) -> Result<Vec<Multiaddr>, String> {
    values
        .into_iter()
        .filter_map(|value| {
            let value = value.trim().to_string();
            (!value.is_empty()).then_some(value)
        })
        .map(|value| {
            value
                .parse::<Multiaddr>()
                .map_err(|err| format!("invalid multiaddr '{value}': {err}"))
        })
        .collect()
}

fn connection_display_name(value: &str) -> Result<&str, &'static str> {
    let name = value.trim();
    if name.is_empty() {
        return Err("Enter a display name before connecting.");
    }
    Ok(name)
}

fn normalize_log_export_path(mut path: PathBuf) -> PathBuf {
    if path.extension().is_none() {
        path.set_extension("jsonl");
    }
    path
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::{allow_offline_start, connection_display_name, normalize_log_export_path};

    #[test]
    fn track_source_rejects_local_files_and_arbitrary_urls_before_launch() {
        for id in ["local-123", "file:///song.mp3", "https://example.org/"] {
            let result = tauri::async_runtime::block_on(super::open_track_source(id.into()));
            assert_eq!(result.unwrap_err(), "This track has no public source page.");
        }
    }

    #[test]
    fn connection_requires_a_nonblank_display_name() {
        assert!(connection_display_name("").is_err());
        assert!(connection_display_name(" \t\u{3000}").is_err());
        assert_eq!(connection_display_name("  小 林  "), Ok("小 林"));
    }

    #[test]
    fn offline_start_respects_a_previously_confirmed_update() {
        let marker =
            std::env::temp_dir().join(format!("light-ear-update-test-{}", std::process::id()));
        assert!(allow_offline_start(&marker, "offline").is_ok());
        std::fs::write(&marker, "1.2.3").unwrap();
        let result = allow_offline_start(&marker, "offline");
        std::fs::remove_file(marker).unwrap();
        assert!(result.unwrap_err().contains("1.2.3"));
    }

    #[test]
    fn normalize_log_export_path_adds_missing_extension() {
        assert_eq!(
            normalize_log_export_path(PathBuf::from("light-ear-log")),
            PathBuf::from("light-ear-log.jsonl")
        );
        assert_eq!(
            normalize_log_export_path(PathBuf::from("light-ear-log.txt")),
            PathBuf::from("light-ear-log.txt")
        );
    }
}

fn main() {
    tauri::Builder::default()
        .manage(BackendState::default())
        .manage(UpdaterState::default())
        .manage(taskbar::UnreadCount::default())
        .plugin(tauri_plugin_clipboard_manager::init())
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_notification::init())
        .plugin(tauri_plugin_updater::Builder::new().build())
        .on_window_event(|window, event| {
            if window.label() == "main" && matches!(event, WindowEvent::Focused(false)) {
                window.state::<BackendState>().voice.blur();
            }
            if window.label() == "main" && matches!(event, WindowEvent::Focused(true)) {
                taskbar::on_focus(window);
            }

            let WindowEvent::CloseRequested { api, .. } = event else {
                return;
            };
            let app = window.app_handle().clone();
            let state = app.state::<BackendState>();
            state.voice.change_room(None);
            if state.closing.swap(true, Ordering::SeqCst) {
                return;
            }

            api.prevent_close();
            let window = window.clone();
            tauri::async_runtime::spawn(async move {
                let state = app.state::<BackendState>();
                shutdown_backend_state(&app, state.inner()).await;
                let _ = window.close();
            });
        })
        .invoke_handler(tauri::generate_handler![
            start_backend,
            join_room,
            leave_room,
            send_chat,
            enqueue_local_audio,
            cancel_audio_import,
            set_media_upload_limit,
            enqueue_online,
            enqueue_bilibili,
            enqueue_netease,
            read_clipboard_text,
            show_queue,
            pause,
            resume,
            seek,
            set_volume,
            list_input_devices,
            voice_status,
            voice_control,
            list_output_devices,
            set_output_device,
            test_output_device,
            skip,
            remove_queue_item,
            move_queue_item,
            vote,
            export_status_logs,
            launch_logs,
            open_log_folder,
            open_track_source,
            report_interface_issue,
            check_for_update,
            install_update,
            shutdown_backend
        ])
        .setup(|app| {
            let events = app.handle().clone();
            let log = DesktopLog::start(app.path().app_log_dir()?, move |record| {
                let _ = events.emit("desktop-log", record);
            })?;
            app.manage(log);
            let main_window = app
                .get_webview_window("main")
                .ok_or_else(|| "main window was not created".to_string())?;
            main_window.set_title("light-ear")?;
            Ok(())
        })
        .build(tauri::generate_context!())
        .expect("failed to build light-ear desktop")
        .run(|app, event| {
            if matches!(event, tauri::RunEvent::Exit) {
                app.state::<DesktopLog>().close();
            }
        });
}
