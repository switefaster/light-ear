use light_ear::core::VoteView;
use std::collections::VecDeque;
use tauri::{AppHandle, Manager};
use tauri_plugin_notification::NotificationExt;

#[derive(Default)]
pub(super) struct VoteNotifications {
    recent: VecDeque<String>,
}

impl VoteNotifications {
    fn new_request(&mut self, vote: &VoteView) -> bool {
        // The proposer already voted. Ballots and queue sync can refresh the same view.
        if !vote.local_eligible || vote.local_vote.is_some() || self.recent.contains(&vote.vote_id)
        {
            return false;
        }
        if self.recent.len() == 64 {
            self.recent.pop_front();
        }
        self.recent.push_back(vote.vote_id.clone());
        true
    }

    pub(super) fn observe(&mut self, app: &AppHandle, vote: &VoteView) {
        if !self.new_request(vote) {
            return;
        }
        // Keep room names, aliases and track titles off the lock screen.
        if app
            .notification()
            .builder()
            .title("light-ear · Room vote")
            .body(format!("Vote to {}.", vote.action_label))
            .show()
            .is_err()
        {
            app.state::<light_ear::desktop_log::DesktopLog>().record(
                light_ear::diagnostics::Event::detail(
                    "vote.notification_failed",
                    "The system notification could not be shown. The vote is available in the room.",
                ),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notify_pending_voters_once_even_across_ballot_updates_and_replays() {
        let mut notifications = VoteNotifications::default();
        let mut vote = VoteView {
            vote_id: "one".into(),
            proposer: "other".into(),
            action_label: "pause playback".into(),
            approvals: 1,
            rejections: 0,
            threshold: 3,
            eligible_peers: 5,
            pending: 4,
            local_vote: None,
            local_eligible: true,
        };
        assert!(notifications.new_request(&vote));
        vote.approvals += 1;
        assert!(!notifications.new_request(&vote));
        vote.vote_id = "two".into();
        assert!(notifications.new_request(&vote));
        vote.vote_id = "one".into();
        assert!(!notifications.new_request(&vote));
        vote.vote_id = "three".into();
        vote.local_eligible = false;
        assert!(!notifications.new_request(&vote));
        vote.local_eligible = true;
        vote.local_vote = Some(true);
        assert!(!notifications.new_request(&vote));
    }
}
