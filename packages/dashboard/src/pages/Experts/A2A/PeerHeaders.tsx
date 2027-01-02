import { Button, Input } from "@octop/ui";
import { Plus, Trash2 } from "lucide-react";
import { useTranslation } from "react-i18next";
import type { HeaderRow } from "./peerCredentials";

export function PeerHeaders({
  rows,
  busy,
  change,
}: {
  rows: HeaderRow[];
  busy: boolean;
  change: (rows: HeaderRow[]) => void;
}) {
  const { t } = useTranslation();
  return (
    <div className="space-y-2">
      <p className="text-xs text-muted-foreground">{t("a2a.headerHint")}</p>
      {rows.map((row, index) => (
        <div key={index} className="flex items-center gap-2">
          <Input
            aria-label={t("a2a.headerName", { index: index + 1 })}
            placeholder="X-API-Key"
            autoComplete="off"
            disabled={busy}
            maxLength={64}
            value={row.name}
            onChange={(e) =>
              change(
                rows.map((r, i) =>
                  i === index ? { ...r, name: e.target.value } : r,
                ),
              )
            }
          />
          <Input
            type="password"
            aria-label={t("a2a.headerValue", { index: index + 1 })}
            placeholder={t("a2a.headerPlaceholder")}
            autoComplete="new-password"
            disabled={busy}
            maxLength={512}
            value={row.value}
            onChange={(e) =>
              change(
                rows.map((r, i) =>
                  i === index ? { ...r, value: e.target.value } : r,
                ),
              )
            }
          />
          <Button
            type="text"
            aria-label={t("a2a.headerRemove", { index: index + 1 })}
            disabled={busy}
            icon={<Trash2 size={15} />}
            onClick={() => change(rows.filter((_, i) => i !== index))}
          />
        </div>
      ))}
      <Button
        type="text"
        disabled={busy || rows.length >= 8}
        icon={<Plus size={15} />}
        onClick={() => change([...rows, { name: "", value: "" }])}
      >
        {t("a2a.headerAdd")}
      </Button>
    </div>
  );
}
