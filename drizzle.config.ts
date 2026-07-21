import { defineConfig } from 'drizzle-kit';

export default defineConfig({
  dialect: 'postgresql',
  schema: './src/database/schema.ts',
  out: './drizzle',
  dbCredentials: {
    url:
      process.env.DATABASE_URL ??
      'postgres://credential:credential@localhost:5432/credential_pipeline',
  },
  migrations: {
    prefix: 'timestamp',
  },
  strict: true,
  verbose: true,
});
