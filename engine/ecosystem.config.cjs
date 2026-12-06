// pm2: giữ tiến trình nhận WebSocket chạy liên tục, tự khởi động lại khi crash.
// pm2 start ecosystem.config.cjs   |   pm2 logs ingest   |   pm2 stop ingest
module.exports = {
  apps: [
    {
      name: "ingest",
      script: "src/ingestion/run.js",
      cwd: __dirname,
      interpreter: "node",
      instances: 1, // chỉ 1 tiến trình ghi DB
      exec_mode: "fork",
      autorestart: true,
      restart_delay: 2000,
      exp_backoff_restart_delay: 1000,
      max_restarts: 1000,
      min_uptime: "10s",
      kill_timeout: 10000, // cho shutdown() chờ việc đang xử lý xong
      out_file: "logs/ingest.out.log",
      error_file: "logs/ingest.err.log",
      merge_logs: true,
      time: true,
      env: { NODE_NO_WARNINGS: "1" },
    },
  ],
};
