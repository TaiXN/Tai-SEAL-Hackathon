// pm2: giữ ResponseEngine (C#) chạy liên tục, tự khởi động lại khi crash.
// Build trước:  dotnet build src/ResponseEngine -c Release
// pm2 start ecosystem.config.cjs  |  pm2 logs engine  |  pm2 restart engine
const path = require("path");

module.exports = {
  apps: [
    {
      name: "engine",
      script: "dotnet",
      args: ["src/ResponseEngine/bin/Release/net10.0/ResponseEngine.dll"],
      cwd: __dirname,
      interpreter: "none",
      instances: 1, // chỉ 1 tiến trình ghi DB
      exec_mode: "fork",
      autorestart: true,
      restart_delay: 2000,
      exp_backoff_restart_delay: 1000,
      max_restarts: 1000,
      min_uptime: "10s",
      kill_timeout: 20000,
      out_file: path.join(__dirname, "logs/engine.out.log"),
      error_file: path.join(__dirname, "logs/engine.err.log"),
      merge_logs: true,
      time: true,
      env: {
        ASPNETCORE_URLS: "http://localhost:5080",
        DOTNET_ENVIRONMENT: "Production",
        Logging__Console__FormatterName: "simple",
        Logging__Console__FormatterOptions__SingleLine: "true",
      },
    },
  ],
};
