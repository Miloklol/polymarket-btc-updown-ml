const sqlClient = new Bun.SQL({
  host: process.env.POSTGRES_HOST ?? "localhost",
  port: Number(process.env.POSTGRES_PORT ?? "5432"),
  user: process.env.POSTGRES_USER ?? "polygram",
  database: process.env.POSTGRES_DATABASE ?? "polygram_v2",
  password: process.env.POSTGRES_PASSWORD ?? "polygram",
});

export default sqlClient;
