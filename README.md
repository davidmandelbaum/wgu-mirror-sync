Nightly copy of NYC Open Data datasets into a private Cloudflare R2 bucket, read by What's Going Up?
(https://whats-going-up.vercel.app) so a new address's city records show in seconds.

The code here is copied from the site's own repository; changes are made there. The workflow needs these repository
secrets: R2_ACCOUNT_ID, R2_BUCKET, R2_SYNC_ACCESS_KEY_ID, R2_SYNC_SECRET_ACCESS_KEY, SOCRATA_SYNC_APP_TOKEN.
