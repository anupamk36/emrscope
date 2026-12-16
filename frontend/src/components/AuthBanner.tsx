// The banner for AWS credential problems; its wording depends on the error kind.
import { AuthRequiredError } from "../api";

interface Props {
  error: AuthRequiredError;
  /** The profile the failed request used; "" for the default credential chain. */
  profile: string;
}

const RESTART = "or re-export fresh temporary credentials and restart ";

export default function AuthBanner({ error, profile }: Props) {
  const hint = error.hint;
  switch (error.kind) {
    case "expired":
      return (
        <div className="banner banner-critical" role="alert">
          <p>Your AWS SSO session expired — run <code>{hint ?? "aws sso login"}</code></p>
          {!profile && <p>{RESTART}<code>emrscope ui</code></p>}
        </div>
      );
    case "denied":
      return (
        <div className="banner banner-critical" role="alert">
          <p>AWS denied a request emrscope needs. {error.message}</p>
          <p>
            Run <code>{hint ?? "emrscope iam-policy"}</code> to see the permissions to grant.
          </p>
        </div>
      );
    case "profile_missing":
    case "no_credentials":
      return (
        <div className="banner banner-warning" role="alert">
          <p>AWS credentials are not configured. {error.message}</p>
          {hint && <p>Set them up with <code>{hint}</code></p>}
          {error.kind === "no_credentials" && !profile && (
            <p>or export temporary AWS credentials in the terminal and restart <code>emrscope ui</code></p>
          )}
        </div>
      );
    default:
      return (
        <div className="banner banner-critical" role="alert">
          <p>AWS authentication failed. {error.message}</p>
          {hint && <p>Try <code>{hint}</code></p>}
        </div>
      );
  }
}
