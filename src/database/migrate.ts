import { resolve } from 'path';
import { drizzle } from 'drizzle-orm/node-postgres';
import { migrate as runMigrations } from 'drizzle-orm/node-postgres/migrator';
import { Pool } from 'pg';
import { config } from '../config';

async function migrate(): Promise<void> {
  const pool = new Pool({ connectionString: config.databaseUrl });
  try {
    await runMigrations(drizzle(pool), {
      migrationsFolder: resolve(process.cwd(), 'drizzle'),
    });
    console.log('Database migrations are current');
  } finally {
    await pool.end();
  }
}

void migrate().catch((error: unknown) => {
  console.error(error);
  process.exitCode = 1;
});
