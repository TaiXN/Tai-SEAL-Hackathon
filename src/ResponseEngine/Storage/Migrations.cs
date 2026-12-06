namespace ResponseEngine.Storage;

/// <summary>
/// Schema theo phiên bản (PRAGMA user_version).
/// v1 giữ y hệt bản Node.js cũ để mở được DB đã thu thập trước đó.
/// </summary>
internal static class Migrations
{
    private static readonly string[] Steps =
    [
        // ---------- v1: ingestion + hàng đợi bền vững ----------
        """
        CREATE TABLE connections (
          id            INTEGER PRIMARY KEY,
          url           TEXT NOT NULL,
          opened_at     INTEGER NOT NULL,
          closed_at     INTEGER,
          close_code    INTEGER,
          close_reason  TEXT,
          track_code    TEXT,
          environment   TEXT,
          stream_mode   TEXT
        );

        CREATE TABLE raw_messages (
          id             INTEGER PRIMARY KEY,
          connection_id  INTEGER REFERENCES connections(id),
          received_at    INTEGER NOT NULL,
          kind           TEXT NOT NULL,
          event_id       TEXT,
          data           TEXT NOT NULL
        );
        CREATE INDEX idx_raw_event_id ON raw_messages(event_id);

        CREATE TABLE events (
          event_id            TEXT PRIMARY KEY,
          business_event_id   TEXT,
          run_id              TEXT NOT NULL,
          parent_run_id       TEXT,
          cycle_id            INTEGER,
          sequence_number     INTEGER NOT NULL,
          event_time          TEXT,
          sent_at             REAL,
          source_event_id     TEXT,
          is_replay           INTEGER NOT NULL DEFAULT 0,
          scoring_eligible    INTEGER,
          environment         TEXT,
          message_id          TEXT,
          parent_message_id   TEXT,
          conversation_id     TEXT,
          social_user_id      TEXT,
          post_id             TEXT,
          film_id             TEXT,
          platform            TEXT,
          topic               TEXT,
          priority            TEXT,
          spam                INTEGER,
          created_at          TEXT,
          content             TEXT,
          payload_json        TEXT NOT NULL,
          first_raw_id        INTEGER NOT NULL REFERENCES raw_messages(id),
          first_received_at   INTEGER NOT NULL,
          last_received_at    INTEGER NOT NULL,
          delivery_count      INTEGER NOT NULL DEFAULT 1,
          status              TEXT NOT NULL DEFAULT 'pending',
          attempts            INTEGER NOT NULL DEFAULT 0,
          last_error          TEXT,
          next_attempt_at     INTEGER,
          processing_started_at INTEGER,
          processed_at        INTEGER
        );
        CREATE INDEX idx_events_status        ON events(status, first_raw_id);
        CREATE INDEX idx_events_conversation  ON events(conversation_id, created_at);
        CREATE INDEX idx_events_business      ON events(business_event_id);
        CREATE INDEX idx_events_run_seq       ON events(run_id, sequence_number);
        CREATE INDEX idx_events_film          ON events(film_id);

        CREATE TABLE rejected_events (
          id           INTEGER PRIMARY KEY,
          raw_id       INTEGER NOT NULL REFERENCES raw_messages(id),
          received_at  INTEGER NOT NULL,
          reason       TEXT NOT NULL,
          event_id     TEXT
        );

        CREATE TABLE sequence_gaps (
          id           INTEGER PRIMARY KEY,
          run_id       TEXT NOT NULL,
          from_seq     INTEGER NOT NULL,
          to_seq       INTEGER NOT NULL,
          missing      INTEGER NOT NULL,
          detected_at  INTEGER NOT NULL
        );
        """,

        // ---------- v2: dữ liệu tra cứu từ bộ Films/Users (Excel) ----------
        // Thời gian giữ dạng text 'YYYY-MM-DD HH:MM:SS' GMT+7 như nguồn: so sánh chuỗi = so sánh thời gian.
        """
        CREATE TABLE dataset_imports (
          workbook      TEXT PRIMARY KEY,           -- films | users
          file_name     TEXT NOT NULL,
          sha256        TEXT NOT NULL,
          imported_at   INTEGER NOT NULL,
          row_counts    TEXT NOT NULL               -- JSON {table: rows}
        );

        CREATE TABLE ref_films (
          film_id         TEXT PRIMARY KEY,
          title           TEXT NOT NULL,
          content_type    TEXT,
          genre           TEXT,
          subgenre        TEXT,
          language        TEXT,
          origin_country  TEXT,
          age_rating      TEXT,
          release_at      TEXT,
          runtime_minutes INTEGER,
          synopsis        TEXT,
          access_tier     TEXT,
          status          TEXT
        );
        CREATE INDEX idx_ref_films_title ON ref_films(title);

        CREATE TABLE ref_episodes (
          episode_id      TEXT PRIMARY KEY,
          film_id         TEXT NOT NULL,
          season          INTEGER,
          episode_number  INTEGER,
          episode_title   TEXT,
          runtime_minutes INTEGER,
          available_from  TEXT,                     -- lịch CUỐI CÙNG, không dùng để trả lời theo thời điểm
          is_finale       INTEGER
        );
        CREATE INDEX idx_ref_episodes_film ON ref_episodes(film_id, season, episode_number);

        CREATE TABLE ref_schedule_history (
          schedule_id           TEXT PRIMARY KEY,
          film_id               TEXT NOT NULL,
          episode_id            TEXT,
          announced_at          TEXT,
          scheduled_release_at  TEXT,
          valid_from            TEXT NOT NULL,
          valid_to              TEXT,               -- NULL = chưa bị thay thế
          channel               TEXT,
          note                  TEXT
        );
        CREATE INDEX idx_ref_schedule_episode ON ref_schedule_history(episode_id, valid_from);
        CREATE INDEX idx_ref_schedule_film    ON ref_schedule_history(film_id, valid_from);

        CREATE TABLE ref_knowledge (
          source_id   TEXT PRIMARY KEY,
          category    TEXT,
          topic       TEXT,
          title       TEXT,
          sub_title   TEXT,
          content     TEXT,
          text        TEXT,
          urls        TEXT,
          film_id     TEXT,
          valid_from  TEXT NOT NULL,
          valid_to    TEXT,
          updated_at  TEXT
        );
        CREATE INDEX idx_ref_knowledge_film  ON ref_knowledge(film_id, topic);
        CREATE INDEX idx_ref_knowledge_topic ON ref_knowledge(topic, valid_from);

        CREATE TABLE ref_qa (
          qa_id     TEXT PRIMARY KEY,              -- 'QA' + STT
          stt       INTEGER NOT NULL,
          section   TEXT,
          question  TEXT,
          answer    TEXT
        );

        CREATE TABLE ref_brand_policy (
          policy_id       TEXT PRIMARY KEY,
          policy_group    TEXT,
          rule            TEXT,
          severity        TEXT,
          example         TEXT,
          effective_from  TEXT
        );

        CREATE TABLE ref_automation_policy (
          rule_id        TEXT PRIMARY KEY,
          rule_type      TEXT,
          condition      TEXT,
          action         TEXT,
          setting_value  TEXT,
          comment        TEXT
        );

        CREATE TABLE ref_social_profiles (
          social_user_id      TEXT PRIMARY KEY,
          platform            TEXT,
          display_alias       TEXT,
          profile_created_at  TEXT,
          is_brand_account    INTEGER,
          moderation_note     TEXT
        );
        """,
    ];

    public static int LatestVersion => Steps.Length;

    public static void Apply(Db db)
    {
        var current = db.Read(c => Convert.ToInt32(c.Cmd(null, "PRAGMA user_version").ExecuteScalar()));
        for (var v = current + 1; v <= Steps.Length; v++)
        {
            var version = v;
            db.Write((c, tx) =>
            {
                c.Cmd(tx, Steps[version - 1]).ExecuteNonQuery();
                c.Cmd(tx, $"PRAGMA user_version = {version}").ExecuteNonQuery();
            });
        }
    }
}
