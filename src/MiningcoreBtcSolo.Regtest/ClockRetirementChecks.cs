using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using MiningcoreBtcSolo.Metrics;
using MiningcoreBtcSolo.Rpc;
using MiningcoreBtcSolo.Stratum;
using MiningcoreBtcSolo.Submit;
using MiningcoreBtcSolo.Template;
using NBitcoin;

namespace MiningcoreBtcSolo.Regtest;

internal static class ClockRetirementChecks
{
    private static readonly MethodInfo Publish = Method(typeof(TemplateEngine), "PublishJob");
    private static readonly MethodInfo TrackBroadcast = Method(typeof(StratumServer), "TrackCleanBroadcast");
    private static readonly MethodInfo RetirementLoop = Method(typeof(StratumServer), "JobRetirementLoop");
    private static readonly FieldInfo Clients = Field(typeof(StratumServer), "_clients");
    private static readonly FieldInfo LastPrunedEpoch = Field(typeof(StratumServer), "_lastPrunedMinimumEpoch");
    private static readonly FieldInfo ChainTipMismatch = Field(typeof(TemplateEngine), "_chainTipMismatch");

    public static async Task RunAsync()
    {
        var cases = new (string Name, Func<Fixture, Task> Check)[]
        {
            ("normal grace survives UTC forward jump", test_normal_grace_when_utc_jumps_forward_keeps_work),
            ("normal grace becomes block-only after UTC rollback", test_normal_grace_when_utc_rolls_back_expires_at_boundary),
            ("hard age survives UTC forward jump", test_hard_age_when_utc_jumps_forward_keeps_work),
            ("hard age becomes block-only after UTC rollback", test_hard_age_when_utc_rolls_back_expires_at_boundary),
            ("fast share grace never resurrects", test_fast_share_grace_when_utc_rolls_back_stays_block_only),
            ("fast candidate survives UTC forward jump", test_fast_candidate_when_utc_jumps_forward_stays_block_only),
            ("same-parent fast grace starts at delivery", test_fast_same_parent_when_delivery_is_delayed_starts_grace_at_delivery),
            ("authority shortens already retired fast-share grace", test_retired_fast_when_authority_changes_parent_shortens_share_deadline_only),
            ("tombstone survives UTC forward jump", test_tombstone_when_utc_jumps_forward_keeps_expired_status),
            ("tombstone expires after UTC rollback", test_tombstone_when_utc_rolls_back_expires_at_boundary),
            ("explicit UTC overload advances requested time", test_explicit_utc_reclaim_when_given_future_time_preserves_contract),
            ("saved UTC completion stays at the same instant", test_explicit_utc_completion_when_reused_after_clock_jump_keeps_exact_grace),
            ("saved UTC reclaim remains a no-op", test_explicit_utc_reclaim_when_reused_after_clock_rollback_keeps_tombstone),
            ("UTC jump before publication preserves explicit reclaim", test_explicit_utc_reclaim_when_clock_jumps_before_publication_keeps_new_work),
            ("explicit future reclaim keeps its mapped tombstone deadline", test_explicit_future_reclaim_when_internal_time_advances_keeps_mapped_tombstone),
            ("explicit past completion expires on internal elapsed time", test_explicit_past_completion_when_internal_reclaim_runs_uses_event_age),
            ("later clean does not reset earlier grace", test_clean_epochs_when_completed_out_of_order_keep_first_completion),
            ("empty clean broadcast completes before grace", test_clean_broadcast_when_no_recipients_starts_elapsed_grace),
            ("long share grace keeps candidates after hard age", test_long_grace_when_hard_age_elapses_keeps_candidate),
            ("missing clean delivery ends ordinary shares at hard age", test_missing_delivery_when_hard_age_elapses_becomes_block_only),
            ("normal candidate expires at exact lookup boundary", test_normal_candidate_when_deadline_arrives_expires_without_reclaim),
            ("duplicate completion cannot extend candidate lifetime", test_candidate_when_completion_repeats_keeps_first_deadline),
            ("later clean cannot extend earlier candidate lifetime", test_candidate_when_later_clean_arrives_keeps_first_deadline),
            ("paused known jobs remain block-only", test_known_jobs_when_paused_are_block_only),
            ("paused unknown and expired jobs never resurrect", test_unknown_and_expired_jobs_when_paused_stay_unavailable),
            ("normal candidate survives UTC forward jump", f => test_normal_candidate_when_utc_jumps_obeys_elapsed_deadline(f, rollback: false)),
            ("normal candidate expires after UTC rollback", f => test_normal_candidate_when_utc_jumps_obeys_elapsed_deadline(f, rollback: true)),
            ("candidate lifetime is at least existing hard age", test_candidate_when_configured_retention_is_shorter_honors_hard_age),
            ("clean timeout survives UTC forward jump", f => test_clean_timeout_when_utc_jumps_obeys_elapsed_boundary(f, rollback: false)),
            ("clean timeout expires after UTC rollback", f => test_clean_timeout_when_utc_jumps_obeys_elapsed_boundary(f, rollback: true))
        };
        var failures = new List<string>();
        foreach (var (name, check) in cases)
        {
            await using var fixture = new Fixture();
            try
            {
                await check(fixture);
                Console.WriteLine($"PASS clock retirement: {name}");
            }
            catch (Exception ex)
            {
                failures.Add(name);
                Console.WriteLine($"FAIL clock retirement: {name}: {ex.Message}");
            }
        }
        if (failures.Count > 0)
            throw new InvalidOperationException($"Clock retirement checks failed ({failures.Count}/{cases.Length}): {string.Join(", ", failures)}");
        Console.WriteLine($"PASS monotonic clean broadcast and retirement checks ({cases.Length} cases)");
    }

    private static Task test_normal_grace_when_utc_jumps_forward_keeps_work(Fixture f)
    {
        var old = f.AddJob();
        var current = f.AddJob(clean: true);
        f.Complete(current);
        f.Clock.JumpUtc(TimeSpan.FromHours(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.RetiredWithinGrace, "UTC jump consumed an unfinished late-share grace");
        f.Clock.Advance(f.Grace);
        f.Reclaim();
        f.Expect(old, JobLookupStatus.BlockOnly, "late-share grace did not end ordinary-share eligibility at its exact elapsed boundary");
        f.Expect(current, JobLookupStatus.Available, "retirement reclaimed active work");
        return Task.CompletedTask;
    }

    private static Task test_normal_grace_when_utc_rolls_back_expires_at_boundary(Fixture f)
    {
        var old = f.AddJob();
        f.Complete(f.AddJob(clean: true));
        f.Clock.JumpUtc(TimeSpan.FromHours(-1));
        f.Clock.Advance(f.Grace - TimeSpan.FromTicks(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.RetiredWithinGrace, "late-share grace ended before its elapsed boundary");
        f.Clock.Advance(TimeSpan.FromTicks(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.BlockOnly, "UTC rollback postponed the block-only transition after late-share grace");
        return Task.CompletedTask;
    }

    private static Task test_hard_age_when_utc_jumps_forward_keeps_work(Fixture f)
    {
        var old = f.AddJob();
        f.AddJob(clean: true);
        f.Clock.JumpUtc(TimeSpan.FromDays(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.RetiredWithinGrace, "UTC jump consumed the undelivered-job hard age");
        return Task.CompletedTask;
    }

    private static Task test_hard_age_when_utc_rolls_back_expires_at_boundary(Fixture f)
    {
        var old = f.AddJob();
        f.AddJob(clean: true);
        f.Clock.JumpUtc(TimeSpan.FromDays(-1));
        f.Clock.Advance(f.MaxAge);
        f.Reclaim();
        f.Expect(old, JobLookupStatus.BlockOnly, "UTC rollback postponed the undelivered-job block-only transition");
        return Task.CompletedTask;
    }

    private static Task test_fast_share_grace_when_utc_rolls_back_stays_block_only(Fixture f)
    {
        var fast = f.AddJob(source: TemplateSource.P2pFast, authoritative: false);
        f.AddJob(clean: true, parent: 'b');
        f.Clock.Advance(f.Grace);
        f.Expect(fast, JobLookupStatus.BlockOnly, "fast work did not enter block-only grace");
        f.Clock.JumpUtc(TimeSpan.FromHours(-1));
        f.Expect(fast, JobLookupStatus.BlockOnly, "UTC rollback resurrected fast share eligibility");
        return Task.CompletedTask;
    }

    private static Task test_fast_candidate_when_utc_jumps_forward_stays_block_only(Fixture f)
    {
        var fast = f.AddJob(source: TemplateSource.P2pFast, authoritative: false);
        f.AddJob(clean: true, parent: 'b');
        f.Clock.Advance(f.Grace);
        f.Clock.JumpUtc(TimeSpan.FromHours(1));
        f.Expect(fast, JobLookupStatus.BlockOnly, "UTC jump prematurely expired a retained fast block candidate");
        f.Clock.Advance(f.CandidateAge - f.Grace);
        f.Expect(fast, JobLookupStatus.Expired, "fast candidate survived its exact elapsed candidate deadline");
        return Task.CompletedTask;
    }

    private static Task test_fast_same_parent_when_delivery_is_delayed_starts_grace_at_delivery(Fixture f)
    {
        var fast = f.AddJob(source: TemplateSource.P2pFast, authoritative: false);
        var full = f.AddJob(clean: true);
        f.Clock.Advance(f.Grace + TimeSpan.FromSeconds(1));
        f.Clock.JumpUtc(TimeSpan.FromHours(1));
        f.Expect(fast, JobLookupStatus.RetiredWithinGrace, "same-parent fast grace began before clean delivery");
        f.Complete(full);
        f.Clock.Advance(f.Grace - TimeSpan.FromTicks(1));
        f.Expect(fast, JobLookupStatus.RetiredWithinGrace, "same-parent fast grace ended early");
        f.Clock.Advance(TimeSpan.FromTicks(1));
        f.Expect(fast, JobLookupStatus.BlockOnly, "same-parent fast grace did not end after delivery plus grace");
        return Task.CompletedTask;
    }

    private static async Task test_retired_fast_when_authority_changes_parent_shortens_share_deadline_only(Fixture f)
    {
        async Task DispatchCurrentAsync(JobTemplate expected, bool clean)
        {
            using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var dispatched = false;
            try
            {
                await f.Engine.DispatchNotificationsAsync(notify =>
                {
                    if (!ReferenceEquals(notify.Job, expected) || notify.CleanJobs != clean)
                        throw new InvalidOperationException("fast-retirement fixture dispatched a different job or clean contract");
                    dispatched = true;
                    stop.Cancel();
                }, stop.Token);
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested) { }
            if (!dispatched)
                throw new InvalidOperationException("fast-retirement fixture did not dispatch its pending job");
        }

        // Once fast A was dispatched, its same-parent full template is genuinely
        // non-clean. A later speculative fast B then retires A before authority
        // confirms a different parent, while clean delivery is still outstanding.
        var fastA = f.AddJob(clean: true, source: TemplateSource.P2pFast, authoritative: false);
        await DispatchCurrentAsync(fastA, clean: true);
        var fullA = f.AddJob();
        await DispatchCurrentAsync(fullA, clean: false);
        f.Expect(fastA, JobLookupStatus.Available, "same-parent dirty confirmation unexpectedly retired fast A");
        var fastB = f.AddJob(clean: true, source: TemplateSource.P2pFast, authoritative: false, parent: 'b', height: 102);
        var authorityDelay = TimeSpan.FromMilliseconds(500);
        f.Clock.Advance(authorityDelay);
        f.AddJob(clean: true, parent: 'c', height: 102);
        f.Clock.Advance(f.Grace - TimeSpan.FromTicks(1));
        f.Expect(fastA, JobLookupStatus.RetiredWithinGrace, "authority ended fast A grace before its exact new deadline");
        f.Clock.Advance(TimeSpan.FromTicks(1));
        f.Expect(fastA, JobLookupStatus.BlockOnly, "authority failed to shorten already retired fast A share grace");
        f.Expect(fastB, JobLookupStatus.BlockOnly, "authority failed to end different-parent fast B share grace");
        f.Clock.Advance(f.CandidateAge - authorityDelay - f.Grace - TimeSpan.FromTicks(1));
        f.Expect(fastA, JobLookupStatus.BlockOnly, "shortened fast-share grace prematurely removed its candidate");
        f.Clock.Advance(TimeSpan.FromTicks(1));
        f.Expect(fastA, JobLookupStatus.Expired, "later authority extended fast A beyond its first-retirement candidate deadline");
        f.Expect(fastB, JobLookupStatus.BlockOnly, "fast A expiry shortened fast B independent candidate retention");
        f.Clock.Advance(authorityDelay);
        f.Expect(fastB, JobLookupStatus.Expired, "fast B exceeded its independent candidate deadline");
    }

    private static Task test_tombstone_when_utc_jumps_forward_keeps_expired_status(Fixture f)
    {
        f.Config.Stratum.LateShareGraceMs = 0;
        var old = f.AddJob();
        f.Complete(f.AddJob(clean: true));
        f.Clock.Advance(f.CandidateAge);
        f.Reclaim();
        f.Clock.JumpUtc(TimeSpan.FromHours(1));
        f.Expect(old, JobLookupStatus.Expired, "UTC jump prematurely erased an expired-job tombstone");
        return Task.CompletedTask;
    }

    private static Task test_tombstone_when_utc_rolls_back_expires_at_boundary(Fixture f)
    {
        f.Config.Stratum.LateShareGraceMs = 0;
        var old = f.AddJob();
        f.Complete(f.AddJob(clean: true));
        f.Clock.Advance(f.CandidateAge);
        f.Reclaim();
        f.Clock.JumpUtc(TimeSpan.FromHours(-1));
        f.Clock.Advance(f.TombstoneAge);
        f.Reclaim();
        f.Expect(old, JobLookupStatus.Unknown, "UTC rollback postponed expired-job tombstone removal");
        return Task.CompletedTask;
    }

    private static Task test_explicit_utc_reclaim_when_given_future_time_preserves_contract(Fixture f)
    {
        var old = f.AddJob();
        var current = f.AddJob(clean: true);
        var future = f.Clock.GetUtcNow() + f.CandidateAge + TimeSpan.FromSeconds(1);
        f.Engine.ReclaimRetiredJobs(future);
        f.Expect(old, JobLookupStatus.Expired, "explicit future reclaim stopped advancing the requested time");
        f.Engine.ReclaimRetiredJobs(future + f.TombstoneAge);
        f.Expect(old, JobLookupStatus.Unknown, "explicit future reclaim did not remove its elapsed tombstone");
        f.Expect(current, JobLookupStatus.Available, "explicit future reclaim removed active work");
        return Task.CompletedTask;
    }

    private static Task test_clean_epochs_when_completed_out_of_order_keep_first_completion(Fixture f)
    {
        var first = f.AddJob();
        var second = f.AddJob(clean: true);
        var third = f.AddJob(clean: true);
        f.Complete(second);
        f.Clock.Advance(TimeSpan.FromSeconds(1));
        f.Complete(third);
        f.Clock.JumpUtc(TimeSpan.FromHours(-1));
        f.Clock.Advance(TimeSpan.FromSeconds(1));
        f.Reclaim();
        f.Expect(first, JobLookupStatus.BlockOnly, "a later clean epoch reset earlier completed grace");
        f.Expect(second, JobLookupStatus.RetiredWithinGrace, "later completed clean grace ended early");
        f.Clock.Advance(TimeSpan.FromSeconds(1));
        f.Reclaim();
        f.Expect(second, JobLookupStatus.BlockOnly, "coalesced clean grace did not enter block-only retention");
        f.Expect(third, JobLookupStatus.Available, "older clean completion reclaimed current work");
        return Task.CompletedTask;
    }

    private static Task test_explicit_utc_completion_when_reused_after_clock_jump_keeps_exact_grace(Fixture f)
    {
        var old = f.AddJob();
        var current = f.AddJob(clean: true);
        var completedAt = f.Clock.GetUtcNow();
        f.Engine.MarkCleanBroadcastComplete(current.Epoch, completedAt);
        f.Clock.JumpUtc(TimeSpan.FromHours(1));
        f.Engine.MarkCleanBroadcastComplete(current.Epoch, completedAt);
        f.Engine.ReclaimRetiredJobs(completedAt + f.Grace - TimeSpan.FromTicks(1));
        f.Expect(old, JobLookupStatus.RetiredWithinGrace, "saved UTC completion ended grace before its explicit boundary");
        f.Clock.Advance(f.Grace);
        f.Engine.ReclaimRetiredJobs(completedAt + f.Grace);
        f.Expect(old, JobLookupStatus.BlockOnly, "saved UTC completion moved the ordinary-share deadline when the wall clock jumped");
        // An explicit reclaim must reach the candidate deadline before removing
        // the job. Its historically dated tombstone is already in the past here.
        f.Engine.ReclaimRetiredJobs(completedAt + f.CandidateAge);
        f.Expect(old, JobLookupStatus.Unknown, "explicit historical candidate expiry moved when the wall clock jumped");
        return Task.CompletedTask;
    }

    private static Task test_explicit_utc_reclaim_when_reused_after_clock_rollback_keeps_tombstone(Fixture f)
    {
        f.Config.Stratum.LateShareGraceMs = 0;
        var old = f.AddJob();
        var current = f.AddJob(clean: true);
        var completedAt = f.Clock.GetUtcNow();
        f.Engine.MarkCleanBroadcastComplete(current.Epoch, completedAt);
        f.Clock.Advance(f.CandidateAge);
        f.Reclaim();
        var reclaimedAt = f.Clock.GetUtcNow();
        var publications = f.Engine.JobLookupSnapshotPublicationCount;
        f.Clock.JumpUtc(TimeSpan.FromHours(-1));
        f.Engine.ReclaimRetiredJobs(reclaimedAt);
        f.Expect(old, JobLookupStatus.Expired, "saved UTC reclaim erased a still-live tombstone after clock rollback");
        if (f.Engine.JobLookupSnapshotPublicationCount != publications)
            throw new InvalidOperationException("repeated explicit UTC reclaim republished an unchanged lookup");
        f.Engine.ReclaimRetiredJobs(reclaimedAt + f.TombstoneAge);
        f.Expect(old, JobLookupStatus.Unknown, "saved UTC reclaim missed its explicit tombstone expiry");
        return Task.CompletedTask;
    }

    private static Task test_explicit_utc_reclaim_when_clock_jumps_before_publication_keeps_new_work(Fixture f)
    {
        f.Clock.JumpUtc(TimeSpan.FromHours(1));
        var old = f.AddJob();
        var current = f.AddJob(clean: true);
        f.Engine.ReclaimRetiredJobs(f.Clock.GetUtcNow());
        f.Expect(old, JobLookupStatus.RetiredWithinGrace, "explicit current UTC reclaimed newly published work after a clock jump");
        f.Engine.MarkCleanBroadcastComplete(current.Epoch, f.Clock.GetUtcNow());
        f.Clock.Advance(f.Grace - TimeSpan.FromTicks(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.RetiredWithinGrace, "explicit completion used the engine's obsolete UTC origin");
        f.Clock.Advance(TimeSpan.FromTicks(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.BlockOnly, "internal lookup missed block-only retention after explicitly dated grace");
        return Task.CompletedTask;
    }

    private static Task test_explicit_future_reclaim_when_internal_time_advances_keeps_mapped_tombstone(Fixture f)
    {
        var old = f.AddJob();
        f.AddJob(clean: true);
        var future = f.Clock.GetUtcNow() + f.CandidateAge + TimeSpan.FromSeconds(1);
        f.Engine.ReclaimRetiredJobs(future);
        f.Clock.Advance(f.CandidateAge);
        f.Reclaim();
        f.Expect(old, JobLookupStatus.Expired, "internal reclaim reinterpreted an explicit future tombstone");
        f.Clock.Advance(f.TombstoneAge + TimeSpan.FromSeconds(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.Unknown, "mapped explicit future tombstone exceeded its elapsed deadline");
        return Task.CompletedTask;
    }

    private static Task test_explicit_past_completion_when_internal_reclaim_runs_uses_event_age(Fixture f)
    {
        var old = f.AddJob();
        var current = f.AddJob(clean: true);
        var completedAt = f.Clock.GetUtcNow();
        f.Clock.Advance(f.Grace);
        f.Engine.MarkCleanBroadcastComplete(current.Epoch, completedAt);
        f.Reclaim();
        f.Expect(old, JobLookupStatus.BlockOnly, "internal lookup ignored an explicitly dated completion's elapsed age");
        return Task.CompletedTask;
    }

    private static Task test_long_grace_when_hard_age_elapses_keeps_candidate(Fixture f)
    {
        f.Config.Stratum.LateShareGraceMs = 30_000;
        f.Config.Validate();
        var old = f.AddJob();
        f.Complete(f.AddJob(clean: true));
        f.Clock.Advance(f.MaxAge - TimeSpan.FromTicks(1));
        f.Expect(old, JobLookupStatus.RetiredWithinGrace, "existing hard age ended ordinary shares before its boundary");
        f.Clock.Advance(TimeSpan.FromTicks(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.BlockOnly, "15-second hard age discarded a candidate covered by its longer retention");
        f.Clock.Advance(f.Grace - f.MaxAge);
        f.Reclaim();
        f.Expect(old, JobLookupStatus.BlockOnly, "30-second share grace discarded a retained candidate");
        f.Clock.Advance(f.CandidateAge - f.Grace);
        f.Expect(old, JobLookupStatus.Expired, "long share grace extended the candidate deadline");
        return Task.CompletedTask;
    }

    private static Task test_missing_delivery_when_hard_age_elapses_becomes_block_only(Fixture f)
    {
        var old = f.AddJob();
        f.AddJob(clean: true);
        f.Clock.Advance(f.MaxAge - TimeSpan.FromTicks(1));
        f.Expect(old, JobLookupStatus.RetiredWithinGrace, "undelivered clean work lost ordinary-share grace before hard age");
        f.Clock.Advance(TimeSpan.FromTicks(1));
        f.Expect(old, JobLookupStatus.BlockOnly, "missing clean delivery did not stop ordinary shares at hard age");
        f.Reclaim();
        f.Expect(old, JobLookupStatus.BlockOnly, "missing clean delivery caused premature candidate reclamation");
        f.Clock.Advance(f.CandidateAge - f.MaxAge);
        f.Expect(old, JobLookupStatus.Expired, "missing delivery made candidate retention unbounded");
        return Task.CompletedTask;
    }

    private static Task test_normal_candidate_when_deadline_arrives_expires_without_reclaim(Fixture f)
    {
        var old = f.AddJob();
        f.Complete(f.AddJob(clean: true));
        f.Clock.Advance(f.Grace);
        f.Expect(old, JobLookupStatus.BlockOnly, "ordinary grace did not enter candidate-only retention");
        f.Clock.Advance(f.CandidateAge - f.Grace - TimeSpan.FromTicks(1));
        f.Expect(old, JobLookupStatus.BlockOnly, "candidate expired one tick before its retention deadline");
        f.Clock.Advance(TimeSpan.FromTicks(1));
        f.Expect(old, JobLookupStatus.Expired, "candidate lookup waited for the retirement loop after its exact deadline");
        return Task.CompletedTask;
    }

    private static Task test_candidate_when_completion_repeats_keeps_first_deadline(Fixture f)
    {
        var old = f.AddJob();
        var current = f.AddJob(clean: true);
        f.Complete(current);
        var delay = TimeSpan.FromSeconds(10);
        f.Clock.Advance(delay);
        f.Complete(current);
        f.Clock.Advance(f.CandidateAge - delay - TimeSpan.FromTicks(1));
        f.Expect(old, JobLookupStatus.BlockOnly, "duplicate completion shortened retained candidate lifetime");
        f.Clock.Advance(TimeSpan.FromTicks(1));
        f.Expect(old, JobLookupStatus.Expired, "duplicate clean completion extended a retired candidate's deadline");
        return Task.CompletedTask;
    }

    private static Task test_candidate_when_later_clean_arrives_keeps_first_deadline(Fixture f)
    {
        var first = f.AddJob();
        var second = f.AddJob(clean: true);
        f.Complete(second);
        var delay = TimeSpan.FromSeconds(10);
        f.Clock.Advance(delay);
        var third = f.AddJob(clean: true);
        f.Complete(third);
        f.Clock.Advance(f.CandidateAge - delay);
        f.Expect(first, JobLookupStatus.Expired, "a later clean epoch extended the earlier candidate's deadline");
        f.Expect(second, JobLookupStatus.BlockOnly, "an earlier retirement shortened the later candidate's deadline");
        f.Clock.Advance(delay);
        f.Expect(second, JobLookupStatus.Expired, "later retired candidate missed its independent deadline");
        f.Expect(third, JobLookupStatus.Available, "candidate expiry removed current work");
        return Task.CompletedTask;
    }

    private static Task test_known_jobs_when_paused_are_block_only(Fixture f)
    {
        var old = f.AddJob();
        var current = f.AddJob(clean: true);
        f.Complete(current);
        f.SetTipMismatch(true);
        f.Expect(old, JobLookupStatus.BlockOnly, "pausing work discarded an already issued retained candidate");
        f.Expect(current, JobLookupStatus.BlockOnly, "pausing work discarded an already issued active candidate");
        if (f.Engine.TryUseActiveMiningJob(_ => { }) || f.Engine.TryUseAuthoritativeJob(_ => { }))
            throw new InvalidOperationException("candidate-only lookup allowed a paused job to be newly issued");
        f.SetTipMismatch(false);
        f.Expect(old, JobLookupStatus.RetiredWithinGrace, "temporary suspension changed the retained job's original share grace");
        f.Expect(current, JobLookupStatus.Available, "clearing suspension failed to restore current work eligibility");
        return Task.CompletedTask;
    }

    private static Task test_unknown_and_expired_jobs_when_paused_stay_unavailable(Fixture f)
    {
        var old = f.AddJob();
        f.Complete(f.AddJob(clean: true));
        f.Clock.Advance(f.CandidateAge);
        f.SetTipMismatch(true);
        f.Expect(old, JobLookupStatus.Expired, "suspension resurrected an elapsed candidate before reclamation");
        f.Reclaim();
        f.Expect(old, JobLookupStatus.Expired, "suspension resurrected a reclaimed candidate tombstone");
        var text = f.Engine.FindJob("never-issued");
        var numeric = f.Engine.FindJob(ulong.MaxValue);
        if (text.Status != JobLookupStatus.Unknown || numeric.Status != JobLookupStatus.Unknown ||
            text.Job != null || numeric.Job != null)
            throw new InvalidOperationException("suspension turned an unknown job into retained work or an expired known job");
        f.Clock.Advance(f.TombstoneAge);
        f.Reclaim();
        f.Expect(old, JobLookupStatus.Unknown, "suspension resurrected a job after its tombstone elapsed");
        return Task.CompletedTask;
    }

    private static Task test_normal_candidate_when_utc_jumps_obeys_elapsed_deadline(Fixture f, bool rollback)
    {
        var old = f.AddJob();
        f.Complete(f.AddJob(clean: true));
        f.Clock.Advance(f.Grace);
        f.Clock.JumpUtc(TimeSpan.FromDays(rollback ? -1 : 1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.BlockOnly, "UTC change consumed retained candidate time");
        f.Clock.Advance(f.CandidateAge - f.Grace - TimeSpan.FromTicks(1));
        f.Expect(old, JobLookupStatus.BlockOnly, "UTC change ended candidate retention before its monotonic boundary");
        f.Clock.Advance(TimeSpan.FromTicks(1));
        f.Expect(old, JobLookupStatus.Expired, "UTC change extended candidate retention beyond its monotonic deadline");
        return Task.CompletedTask;
    }

    private static Task test_candidate_when_configured_retention_is_shorter_honors_hard_age(Fixture f)
    {
        f.Config.Runtime.RetiredJobMaxAgeSecs = 90;
        f.Config.Validate();
        var old = f.AddJob();
        f.Complete(f.AddJob(clean: true));
        var configuredRetention = TimeSpan.FromSeconds(f.Config.Runtime.BlockCandidateRetentionSecs);
        f.Clock.Advance(configuredRetention);
        f.Expect(old, JobLookupStatus.BlockOnly, "shorter candidate configuration truncated the existing hard-age contract");
        f.Clock.Advance(f.MaxAge - configuredRetention - TimeSpan.FromTicks(1));
        f.Expect(old, JobLookupStatus.BlockOnly, "candidate expired one tick before the larger hard-age boundary");
        f.Clock.Advance(TimeSpan.FromTicks(1));
        f.Expect(old, JobLookupStatus.Expired, "candidate survived max(candidate retention, hard age)");
        return Task.CompletedTask;
    }

    private static async Task test_clean_timeout_when_utc_jumps_obeys_elapsed_boundary(Fixture f, bool rollback)
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        using var miner = new TcpClient();
        var connect = miner.ConnectAsync(IPAddress.Loopback, ((IPEndPoint)listener.LocalEndpoint).Port);
        using var accepted = await listener.AcceptTcpClientAsync();
        await connect;
        using var session = new ClientSession(accepted, f.Config, f.Metrics, f.Clock);
        var server = new StratumServer(f.Config, f.Engine, f.Metrics, f.Clock);
        var clients = (ConcurrentDictionary<Guid, ClientSession>)Clients.GetValue(server)!;
        clients[session.Id] = session;
        TrackBroadcast.Invoke(server, [123L, new[] { session }]);
        f.Clock.JumpUtc(TimeSpan.FromHours(rollback ? -1 : 1));
        var timeout = TimeSpan.FromMilliseconds(f.Config.Stratum.CleanBroadcastTimeoutMs);
        f.Clock.Advance(rollback ? timeout : timeout - TimeSpan.FromTicks(1));
        using var stop = new CancellationTokenSource();
        var loop = (Task)RetirementLoop.Invoke(server, [stop.Token])!;
        try
        {
            await WaitUntilAsync(() => (long)LastPrunedEpoch.GetValue(server)! != long.MinValue);
            var expected = rollback ? 1L : 0L;
            if (Interlocked.Read(ref f.Metrics.CleanBroadcastClientTimeouts) != expected)
                throw new InvalidOperationException(rollback
                    ? "UTC rollback postponed the elapsed clean broadcast timeout"
                    : "UTC jump disconnected a miner before the clean broadcast elapsed deadline");
            if (!rollback)
            {
                f.Clock.Advance(TimeSpan.FromTicks(1));
                await WaitUntilAsync(() => Interlocked.Read(ref f.Metrics.CleanBroadcastClientTimeouts) == 1);
            }
        }
        finally
        {
            stop.Cancel();
            await loop.WaitAsync(TimeSpan.FromSeconds(5));
            await session.StopWriterAsync();
        }
    }

    private static Task test_clean_broadcast_when_no_recipients_starts_elapsed_grace(Fixture f)
    {
        var old = f.AddJob();
        var current = f.AddJob(clean: true);
        var server = new StratumServer(f.Config, f.Engine, f.Metrics, f.Clock);
        TrackBroadcast.Invoke(server, [current.Epoch, Array.Empty<ClientSession>()]);
        f.Clock.JumpUtc(TimeSpan.FromHours(-1));
        f.Clock.Advance(f.Grace - TimeSpan.FromTicks(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.RetiredWithinGrace, "zero-recipient clean broadcast skipped late-share grace");
        f.Clock.Advance(TimeSpan.FromTicks(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.BlockOnly, "zero-recipient clean broadcast did not end ordinary-share grace");
        if (f.Metrics.CleanBroadcasts != 1 || f.Metrics.CleanBroadcastClientTimeouts != 0)
            throw new InvalidOperationException("zero-recipient clean broadcast changed timeout metrics");
        return Task.CompletedTask;
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var wait = Stopwatch.StartNew();
        while (!condition())
        {
            if (wait.Elapsed > TimeSpan.FromSeconds(5))
                throw new TimeoutException("clock retirement observation did not arrive");
            await Task.Delay(5);
        }
    }

    private static MethodInfo Method(Type type, string name) =>
        type.GetMethod(name, BindingFlags.Instance | BindingFlags.NonPublic)
        ?? throw new InvalidOperationException($"{type.Name}.{name} was not found");

    private static FieldInfo Field(Type type, string name) =>
        type.GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)
        ?? throw new InvalidOperationException($"{type.Name}.{name} was not found");

    private sealed class Fixture : IAsyncDisposable
    {
        private readonly DirectoryInfo _root = Directory.CreateTempSubdirectory("solo-retirement-clock-");
        private readonly BitcoinRpcClient _rpc;
        private readonly BlockSubmitQueue _queue;
        private ulong _jobKey;

        public Fixture()
        {
            Config = new AppConfig
            {
                NetworkName = "regtest",
                Bitcoind = new BitcoindConfig { RpcUrl = "http://127.0.0.1:1", RpcUser = "unused", RpcPassword = "unused" },
                Coinbase = new CoinbaseConfig
                {
                    Address = new Key().PubKey.GetAddress(ScriptPubKeyType.Segwit, Network.RegTest).ToString()
                },
                Runtime = new RuntimeConfig { DataDir = _root.FullName }
            };
            Config.Validate();
            _rpc = new BitcoinRpcClient(Config.Bitcoind.RpcUrl, "unused", "unused");
            _queue = new BlockSubmitQueue(Config, _rpc, Metrics);
            Engine = new TemplateEngine(Config, _rpc, Metrics, _queue, Clock);
        }

        public AppConfig Config { get; }
        public ManualClock Clock { get; } = new();
        public MetricsStore Metrics { get; } = new();
        public TemplateEngine Engine { get; }
        public TimeSpan Grace => TimeSpan.FromMilliseconds(Config.Stratum.LateShareGraceMs);
        public TimeSpan MaxAge => TimeSpan.FromSeconds(Config.Runtime.RetiredJobMaxAgeSecs);
        public TimeSpan CandidateAge => TimeSpan.FromSeconds(
            Math.Max(Config.Runtime.BlockCandidateRetentionSecs, Config.Runtime.RetiredJobMaxAgeSecs));
        public TimeSpan TombstoneAge => TimeSpan.FromSeconds(Math.Max(Config.Runtime.RetiredJobMaxAgeSecs, 5));

        public JobTemplate AddJob(bool clean = false, TemplateSource source = TemplateSource.Longpoll,
            bool authoritative = true, char parent = 'a', uint height = 101)
        {
            var key = ++_jobKey;
            var job = new JobTemplate
            {
                Ready = true,
                JobId = key.ToString("x"),
                JobKey = key,
                Source = source,
                Height = height,
                PrevhashBe = new string(parent, 64)
            };
            Publish.Invoke(Engine, [job, clean, authoritative]);
            return job;
        }

        public void Complete(JobTemplate job) => Engine.MarkCleanBroadcastComplete(job.Epoch);
        public void Reclaim() => Engine.ReclaimRetiredJobs();
        public void SetTipMismatch(bool value) => ChainTipMismatch.SetValue(Engine, value ? 1 : 0);

        public void Expect(JobTemplate job, JobLookupStatus expected, string failure)
        {
            var text = Engine.FindJob(job.JobId);
            var numeric = Engine.FindJob(job.JobKey);
            var expectedJob = expected is JobLookupStatus.Available or JobLookupStatus.RetiredWithinGrace or JobLookupStatus.BlockOnly
                ? job : null;
            if (text.Status != expected || numeric.Status != expected ||
                !ReferenceEquals(text.Job, expectedJob) || !ReferenceEquals(numeric.Job, expectedJob))
                throw new InvalidOperationException($"{failure}: expected {expected}, string={text.Status}, numeric={numeric.Status}, " +
                    $"string_payload={text.Job != null}, numeric_payload={numeric.Job != null}");
        }

        public async ValueTask DisposeAsync()
        {
            await _queue.StopAsync(TimeSpan.Zero);
            await Engine.StopAsync();
            _rpc.Dispose();
            _root.Delete(recursive: true);
        }
    }

    private sealed class ManualClock : TimeProvider
    {
        private readonly DateTimeOffset _origin = DateTimeOffset.UtcNow;
        private long _utcTicks;
        private long _elapsedTicks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override DateTimeOffset GetUtcNow() => _origin.AddTicks(Interlocked.Read(ref _utcTicks));
        public override long GetTimestamp() => Interlocked.Read(ref _elapsedTicks);

        public void JumpUtc(TimeSpan delta) => Interlocked.Add(ref _utcTicks, delta.Ticks);

        public void Advance(TimeSpan elapsed)
        {
            Interlocked.Add(ref _elapsedTicks, elapsed.Ticks);
            Interlocked.Add(ref _utcTicks, elapsed.Ticks);
        }
    }
}
