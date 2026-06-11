export const registerProcessLifecycleLogging = (serviceName: string): void => {
  process.on("beforeExit", (code) => {
    console.log(`[${serviceName}] process beforeExit code=${code}`);
  });

  process.on("exit", (code) => {
    console.log(`[${serviceName}] process exit code=${code}`);
  });

  process.on("unhandledRejection", (reason) => {
    console.error(`[${serviceName}] unhandledRejection:`, reason);
  });

  process.on("uncaughtException", (error) => {
    console.error(`[${serviceName}] uncaughtException:`, error);
  });
};
