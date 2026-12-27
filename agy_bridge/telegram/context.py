"""Telegram message context, reply/forward provenance, and rich media formatting."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from agy_bridge.core.store import (
    SENDER_BOT,
    SENDER_BOT_BRIDGE,
    SENDER_BOT_IPC,
    SENDER_USER,
    SENDER_USER_COMMAND,
)
from agy_bridge.telegram.helpers import (
    extract_message_text,
    extract_quote_text,
    render_message_entities,
)


def _seconds_value(val: Any) -> int | None:
    if isinstance(val, timedelta):
        secs = int(val.total_seconds())
        return secs if secs >= 0 else None
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        secs = int(val)
        return secs if secs >= 0 else None
    return None


def _format_duration(val: Any) -> str | None:
    secs = _seconds_value(val)
    if secs is None:
        return None
    hours, rem = divmod(secs, 3600)
    mins, sec = divmod(rem, 60)
    if hours:
        return f"{hours}h {mins:02d}m {sec:02d}s"
    if mins and sec:
        return f"{mins}m {sec}s"
    if mins:
        return f"{mins}m"
    return f"{sec}s"


def _format_local_ts(raw_date: Any) -> str:
    if isinstance(raw_date, datetime):
        dt = (
            raw_date.astimezone()
            if raw_date.tzinfo
            else raw_date.replace(tzinfo=timezone.utc).astimezone()
        )
        return dt.strftime("%Y-%m-%d %H:%M")
    if (
        isinstance(raw_date, (int, float))
        and not isinstance(raw_date, bool)
        and raw_date > 0
    ):
        try:
            return (
                datetime.fromtimestamp(float(raw_date), tz=timezone.utc)
                .astimezone()
                .strftime("%Y-%m-%d %H:%M")
            )
        except Exception:
            return ""
    return ""


def _format_chat_label(chat: Any) -> str:
    if chat is None:
        return ""
    title = str(getattr(chat, "title", None) or "").strip()
    uname = str(getattr(chat, "username", None) or "").strip().lstrip("@")
    if title and uname:
        return f"{title} (@{uname})"
    return title or (f"@{uname}" if uname else "")


def _format_user_label(user: Any, bot_username: str = "") -> str:
    if user is None:
        return ""
    full_name = str(getattr(user, "full_name", None) or "").strip()
    if not full_name:
        first = str(getattr(user, "first_name", None) or "").strip()
        last = str(getattr(user, "last_name", None) or "").strip()
        full_name = " ".join(p for p in (first, last) if p)
    uname = str(getattr(user, "username", None) or "").strip().lstrip("@")
    is_self_bot = bool(
        uname
        and bot_username
        and uname.casefold() == bot_username.casefold()
    )
    is_bot = bool(getattr(user, "is_bot", False))
    meta_tags: list[str] = []
    if uname:
        meta_tags.append(f"@{uname}")
    if is_self_bot:
        meta_tags.append("this bot")
    elif is_bot:
        meta_tags.append("bot")
    if full_name and meta_tags:
        return f"{full_name} ({', '.join(meta_tags)})"
    if full_name:
        return full_name
    if meta_tags:
        return ", ".join(meta_tags)
    return ""


class TelegramContextMixin:
    """Mixin supplying Telegram topic label, media, non-file, forward, and reply formatting."""

    bot_username: str
    store: Any

    @staticmethod
    def _extract_topic_label_info(message: Any) -> tuple[str | None, bool]:
        """Return (label, is_authoritative). Reply-to topic root names are fallback-only."""
        if message is None:
            return None, False
        for container in (
            getattr(message, "forum_topic_created", None),
            getattr(message, "forum_topic_edited", None),
        ):
            name = getattr(container, "name", None)
            if isinstance(name, str) and name.strip():
                return name.strip(), True
        fallback = getattr(
            getattr(message, "reply_to_message", None), "forum_topic_created", None
        )
        name = getattr(fallback, "name", None)
        if isinstance(name, str) and name.strip():
            return name.strip(), False
        return None, False

    @classmethod
    def _extract_topic_label(cls, message: Any) -> str | None:
        return cls._extract_topic_label_info(message)[0]

    @staticmethod
    def _format_media_meta(
        msg: Any, kind: str, obj: Any, *, thumb_only: bool = False
    ) -> str | None:
        """Build concise visible metadata string for an uploaded media item, or None."""
        spoiler = bool(getattr(msg, "has_media_spoiler", False))
        if kind == "document":
            parts: list[str] = []
            mime = str(getattr(obj, "mime_type", None) or "").strip()
            if mime:
                parts.append(mime)
            if spoiler:
                parts.append("spoiler")
            return ", ".join(parts) if parts else None

        if kind == "photo":
            parts = ["photo"]
            w = getattr(obj, "width", None)
            h = getattr(obj, "height", None)
            if isinstance(w, int) and isinstance(h, int) and w > 0 and h > 0:
                parts.append(f"{w}x{h}")
            if spoiler:
                parts.append("spoiler")
            return ", ".join(parts)

        if kind == "audio":
            performer = str(getattr(obj, "performer", None) or "").strip()
            title = str(getattr(obj, "title", None) or "").strip()
            dur = _format_duration(getattr(obj, "duration", None))
            mime = str(getattr(obj, "mime_type", None) or "").strip()
            if performer and title:
                label = f"{performer} - {title}"
            else:
                label = title or performer
            parts = [f"audio: {label}" if label else "audio"]
            if dur:
                parts.append(dur)
            if mime:
                parts.append(mime)
            return ", ".join(parts)

        if kind == "voice":
            parts = ["voice"]
            dur = _format_duration(getattr(obj, "duration", None))
            mime = str(getattr(obj, "mime_type", None) or "").strip()
            if dur:
                parts.append(dur)
            if mime:
                parts.append(mime)
            return ", ".join(parts)

        if kind in ("video", "animation"):
            parts = [kind]
            dur = _format_duration(getattr(obj, "duration", None))
            w = getattr(obj, "width", None)
            h = getattr(obj, "height", None)
            if dur:
                parts.append(dur)
            if isinstance(w, int) and isinstance(h, int) and w > 0 and h > 0:
                parts.append(f"{w}x{h}")
            if kind == "video":
                start_ts = _format_duration(getattr(obj, "start_timestamp", None))
                if start_ts:
                    parts.append(f"start {start_ts}")
            if spoiler:
                parts.append("spoiler")
            return ", ".join(parts)

        if kind == "video_note":
            parts = ["video note"]
            dur = _format_duration(getattr(obj, "duration", None))
            length = getattr(obj, "length", None)
            if dur:
                parts.append(dur)
            if isinstance(length, int) and length > 0:
                parts.append(f"{length}x{length}")
            return ", ".join(parts)

        if kind == "sticker":
            is_anim = bool(getattr(obj, "is_animated", False))
            is_vid = bool(getattr(obj, "is_video", False))
            prefix = (
                "animated sticker"
                if is_anim
                else ("video sticker" if is_vid else "sticker")
            )
            if thumb_only:
                prefix = f"{prefix} thumbnail"
            parts = [prefix]
            emoji = str(getattr(obj, "emoji", None) or "").strip()
            set_name = str(getattr(obj, "set_name", None) or "").strip()
            stype = str(getattr(obj, "type", None) or "").strip().lower()
            if emoji:
                parts.append(f"emoji: {emoji}")
            if set_name:
                parts.append(f"set: {set_name}")
            if stype and stype != "regular":
                parts.append(stype)
            return ", ".join(parts)

        return None

    @classmethod
    def _describe_message_media(cls, msg: Any) -> str | None:
        spoiler = bool(getattr(msg, "has_media_spoiler", False))
        doc = getattr(msg, "document", None)
        if doc is not None:
            fname = str(getattr(doc, "file_name", None) or "").strip()
            mime = str(getattr(doc, "mime_type", None) or "").strip()
            parts: list[str] = [f"document: {fname}" if fname else "document"]
            if mime:
                parts.append(mime)
            if spoiler:
                parts.append("spoiler")
            return f"[{', '.join(parts)}]"

        photos = getattr(msg, "photo", None)
        if photos:
            best = max(photos, key=lambda p: getattr(p, "file_size", None) or 0)
            parts = ["photo"]
            w = getattr(best, "width", None)
            h = getattr(best, "height", None)
            if isinstance(w, int) and isinstance(h, int) and w > 0 and h > 0:
                parts.append(f"{w}x{h}")
            if spoiler:
                parts.append("spoiler")
            return f"[{', '.join(parts)}]"

        audio = getattr(msg, "audio", None)
        if audio is not None:
            performer = str(getattr(audio, "performer", None) or "").strip()
            title = str(getattr(audio, "title", None) or "").strip()
            fname = str(getattr(audio, "file_name", None) or "").strip()
            label = (
                f"{performer} - {title}"
                if (performer and title)
                else (title or performer or fname)
            )
            parts = [f"audio: {label}" if label else "audio"]
            dur = _format_duration(getattr(audio, "duration", None))
            if dur:
                parts.append(dur)
            return f"[{', '.join(parts)}]"

        voice = getattr(msg, "voice", None)
        if voice is not None:
            dur = _format_duration(getattr(voice, "duration", None))
            return f"[voice message, {dur}]" if dur else "[voice message]"

        for kind in ("video", "animation"):
            obj = getattr(msg, kind, None)
            if obj is not None:
                fname = str(getattr(obj, "file_name", None) or "").strip()
                parts = [f"{kind}: {fname}" if fname else kind]
                dur = _format_duration(getattr(obj, "duration", None))
                w = getattr(obj, "width", None)
                h = getattr(obj, "height", None)
                if dur:
                    parts.append(dur)
                if isinstance(w, int) and isinstance(h, int) and w > 0 and h > 0:
                    parts.append(f"{w}x{h}")
                if spoiler:
                    parts.append("spoiler")
                return f"[{', '.join(parts)}]"

        vnote = getattr(msg, "video_note", None)
        if vnote is not None:
            parts = ["video note"]
            dur = _format_duration(getattr(vnote, "duration", None))
            length = getattr(vnote, "length", None)
            if dur:
                parts.append(dur)
            if isinstance(length, int) and length > 0:
                parts.append(f"{length}x{length}")
            return f"[{', '.join(parts)}]"

        sticker = getattr(msg, "sticker", None)
        if sticker is not None:
            is_anim = bool(getattr(sticker, "is_animated", False))
            is_vid = bool(getattr(sticker, "is_video", False))
            kind_lbl = (
                "animated sticker"
                if is_anim
                else ("video sticker" if is_vid else "sticker")
            )
            emoji = str(getattr(sticker, "emoji", None) or "").strip()
            set_name = str(getattr(sticker, "set_name", None) or "").strip()
            parts = [f"{kind_lbl}: {emoji}" if emoji else kind_lbl]
            if set_name:
                parts.append(f"set: {set_name}")
            return f"[{', '.join(parts)}]"

        return None

    @classmethod
    def _describe_non_file_content(cls, msg: Any) -> str | None:
        """Describe non-file Telegram message structures (location, poll, checklist, etc.)."""
        if msg is None:
            return None
        lines: list[str] = []

        venue = getattr(msg, "venue", None)
        if venue is not None:
            vtitle = str(getattr(venue, "title", None) or "").strip()
            vaddr = str(getattr(venue, "address", None) or "").strip()
            vloc = getattr(venue, "location", None) or getattr(msg, "location", None)
            vparts: list[str] = []
            if vtitle:
                vparts.append(vtitle)
            if vaddr:
                vparts.append(vaddr)
            lat = getattr(vloc, "latitude", None)
            lon = getattr(vloc, "longitude", None)
            if isinstance(lat, (int, float)) and isinstance(lon, (int, float)):
                vparts.append(f"coords: {lat:.6f}, {lon:.6f}")
            gpid = str(getattr(venue, "google_place_id", None) or "").strip()
            fsid = str(getattr(venue, "foursquare_id", None) or "").strip()
            if gpid:
                vparts.append(f"google_place_id: {gpid}")
            elif fsid:
                vparts.append(f"foursquare_id: {fsid}")
            body = " — ".join(vparts[:2])
            if len(vparts) > 2:
                body = f"{body} ({'; '.join(vparts[2:])})" if body else "; ".join(vparts[2:])
            lines.append(f"[Venue: {body}]" if body else "[Venue]")
        else:
            loc = getattr(msg, "location", None)
            if loc is not None:
                lat = getattr(loc, "latitude", None)
                lon = getattr(loc, "longitude", None)
                coords = (
                    f"{lat:.6f}, {lon:.6f}"
                    if isinstance(lat, (int, float)) and isinstance(lon, (int, float))
                    else "unknown coordinates"
                )
                live_str = _format_duration(getattr(loc, "live_period", None))
                header = "Live location" if live_str else "Location"
                meta_parts: list[str] = []
                if live_str:
                    meta_parts.append(f"for {live_str}")
                acc = getattr(loc, "horizontal_accuracy", None)
                if isinstance(acc, (int, float)) and not isinstance(acc, bool):
                    meta_parts.append(f"accuracy ~{acc:g}m")
                hdg = getattr(loc, "heading", None)
                if isinstance(hdg, int) and not isinstance(hdg, bool):
                    meta_parts.append(f"heading {hdg}°")
                rad = getattr(loc, "proximity_alert_radius", None)
                if isinstance(rad, int) and not isinstance(rad, bool):
                    meta_parts.append(f"alert {rad}m")
                suffix = f" ({', '.join(meta_parts)})" if meta_parts else ""
                lines.append(f"[{header}: {coords}{suffix}]")

        contact = getattr(msg, "contact", None)
        if contact is not None:
            first = str(getattr(contact, "first_name", None) or "").strip()
            last = str(getattr(contact, "last_name", None) or "").strip()
            cname = " ".join(p for p in (first, last) if p)
            phone = str(getattr(contact, "phone_number", None) or "").strip()
            cparts: list[str] = []
            if cname:
                cparts.append(cname)
            if phone:
                cparts.append(phone)
            uid = getattr(contact, "user_id", None)
            if isinstance(uid, int) and not isinstance(uid, bool):
                cparts.append(f"user_id={uid}")
            vcard = str(getattr(contact, "vcard", None) or "").strip()
            if vcard:
                compact_vc = "; ".join(ln.strip() for ln in vcard.splitlines() if ln.strip())
                if len(compact_vc) > 300:
                    compact_vc = compact_vc[:299].rstrip() + "…"
                cparts.append(f"vcard: {compact_vc}")
            lines.append(f"[Contact: {', '.join(cparts)}]" if cparts else "[Contact]")

        poll = getattr(msg, "poll", None)
        if poll is not None:
            ptype = "Quiz" if str(getattr(poll, "type", "") or "").lower() == "quiz" else "Poll"
            flags: list[str] = []
            if getattr(poll, "is_closed", False):
                flags.append("closed")
            if getattr(poll, "is_anonymous", True) is False:
                flags.append("non-anonymous")
            if getattr(poll, "allows_multiple_answers", False):
                flags.append("multiple answers")
            question = render_message_entities(
                str(getattr(poll, "question", None) or ""),
                getattr(poll, "question_entities", None),
            ).strip()
            flag_str = f" ({', '.join(flags)})" if flags else ""
            poll_lines = [f"[{ptype}{flag_str}: {question}" if question else f"[{ptype}{flag_str}:"]
            pdesc = render_message_entities(
                str(getattr(poll, "description", None) or ""),
                getattr(poll, "description_entities", None),
            ).strip()
            if pdesc:
                poll_lines.append(pdesc)
            correct_ids: set[int] = set()
            cids = getattr(poll, "correct_option_ids", None)
            if cids is not None:
                for citem in cids:
                    if isinstance(citem, int) and not isinstance(citem, bool):
                        correct_ids.add(citem)
            else:
                cid = getattr(poll, "correct_option_id", None)
                if isinstance(cid, int) and not isinstance(cid, bool):
                    correct_ids.add(cid)
            for idx, opt in enumerate(getattr(poll, "options", None) or (), start=1):
                otext = render_message_entities(
                    str(getattr(opt, "text", None) or ""),
                    getattr(opt, "text_entities", None),
                ).strip()
                votes = getattr(opt, "voter_count", None)
                mark = " ✓" if (idx - 1) in correct_ids else ""
                vstr = (
                    f" ({votes} vote{'s' if votes != 1 else ''})"
                    if isinstance(votes, int) and not isinstance(votes, bool) and votes > 0
                    else ""
                )
                poll_lines.append(f"  {idx}. {otext}{mark}{vstr}")
            exp = render_message_entities(
                str(getattr(poll, "explanation", None) or ""),
                getattr(poll, "explanation_entities", None),
            ).strip()
            if exp:
                poll_lines.append(f"  Explanation: {exp}")
            poll_lines[-1] = poll_lines[-1] + "]"
            lines.append("\n".join(poll_lines))

        cl = getattr(msg, "checklist", None)
        if cl is not None:
            cl_title = render_message_entities(
                str(getattr(cl, "title", None) or ""),
                getattr(cl, "title_entities", None),
            ).strip()
            cl_lines = [f"[Checklist: {cl_title}" if cl_title else "[Checklist:"]
            for t in (getattr(cl, "tasks", None) or ()):
                done = any(
                    getattr(t, attr, None) is not None
                    for attr in ("completion_date", "completed_by_user", "completed_by_chat")
                )
                tid = getattr(t, "id", None)
                ttext = render_message_entities(
                    str(getattr(t, "text", None) or ""),
                    getattr(t, "text_entities", None),
                ).strip()
                id_tag = f"(#{tid}) " if isinstance(tid, int) and not isinstance(tid, bool) else ""
                cl_lines.append(f"  - [{'x' if done else ' '}] {id_tag}{ttext}")
            cl_lines[-1] = cl_lines[-1] + "]"
            lines.append("\n".join(cl_lines))

        cl_done = getattr(msg, "checklist_tasks_done", None)
        if cl_done is not None:
            cm = getattr(cl_done, "checklist_message", None)
            cm_id = getattr(cm, "message_id", None)
            task_map: dict[int, str] = {}
            cm_cl = getattr(cm, "checklist", None)
            for t in (getattr(cm_cl, "tasks", None) or ()):
                tid = getattr(t, "id", None)
                if isinstance(tid, int):
                    task_map[tid] = str(getattr(t, "text", None) or "").strip()

            def _fmt_task_ids(ids: Any) -> str:
                out_t: list[str] = []
                for tid in (ids or ()):
                    label = task_map.get(tid, "")
                    out_t.append(f'#{tid} ("{label}")' if label else f"#{tid}")
                return ", ".join(out_t)

            done_str = _fmt_task_ids(getattr(cl_done, "marked_as_done_task_ids", None))
            undone_str = _fmt_task_ids(getattr(cl_done, "marked_as_not_done_task_ids", None))
            cl_hdr = f"checklist #{cm_id}" if isinstance(cm_id, int) else "checklist"
            ev_parts: list[str] = []
            if done_str:
                ev_parts.append(f"marked done: {done_str}")
            if undone_str:
                ev_parts.append(f"marked not done: {undone_str}")
            lines.append(
                f"[Checklist update on {cl_hdr}: {'; '.join(ev_parts)}]"
                if ev_parts
                else f"[Checklist update on {cl_hdr}]"
            )

        cl_added = getattr(msg, "checklist_tasks_added", None)
        if cl_added is not None:
            cm = getattr(cl_added, "checklist_message", None)
            cm_id = getattr(cm, "message_id", None)
            added = [
                str(getattr(t, "text", None) or "").strip()
                for t in (getattr(cl_added, "tasks", None) or ())
                if str(getattr(t, "text", None) or "").strip()
            ]
            cl_hdr = f"checklist #{cm_id}" if isinstance(cm_id, int) else "checklist"
            if added:
                lines.append(f"[Checklist tasks added to {cl_hdr}: {', '.join(added)}]")
            else:
                lines.append(f"[Checklist tasks added to {cl_hdr}]")

        for pattr, pverb in (("poll_option_added", "added to"), ("poll_option_deleted", "removed from")):
            p_ev = getattr(msg, pattr, None)
            if p_ev is not None:
                pm = getattr(p_ev, "poll_message", None)
                pm_id = getattr(pm, "message_id", None)
                otext = render_message_entities(
                    str(getattr(p_ev, "option_text", None) or ""),
                    getattr(p_ev, "option_text_entities", None),
                ).strip()
                phdr = f"poll #{pm_id}" if isinstance(pm_id, int) else "poll"
                lines.append(
                    f'[Poll option {pverb} {phdr}: "{otext}"]'
                    if otext
                    else f"[Poll option {pverb} {phdr}]"
                )

        dice = getattr(msg, "dice", None)
        if dice is not None:
            emoji = str(getattr(dice, "emoji", None) or "🎲").strip()
            val = getattr(dice, "value", None)
            lines.append(
                f"[Dice: {emoji} rolled {val}]" if val is not None else f"[Dice: {emoji}]"
            )

        story = getattr(msg, "story", None)
        if story is not None:
            chat_lbl = _format_chat_label(getattr(story, "chat", None))
            sid = getattr(story, "id", None)
            sparts: list[str] = []
            if chat_lbl:
                sparts.append(f"from {chat_lbl}")
            if isinstance(sid, int) and not isinstance(sid, bool):
                sparts.append(f"story #{sid}")
            lines.append(
                f"[Telegram story ({', '.join(sparts)})]" if sparts else "[Telegram story]"
            )

        game = getattr(msg, "game", None)
        if game is not None:
            gtitle = str(getattr(game, "title", None) or "").strip()
            gdesc = str(getattr(game, "description", None) or "").strip()
            gtext = render_message_entities(
                str(getattr(game, "text", None) or ""),
                getattr(game, "text_entities", None),
            ).strip()
            gbody = " — ".join(p for p in (gtitle, gdesc) if p)
            if gtext:
                gbody = f"{gbody}\n{gtext}" if gbody else gtext
            lines.append(f"[Game: {gbody}]" if gbody else "[Game]")

        inv = getattr(msg, "invoice", None)
        if inv is not None:
            ititle = str(getattr(inv, "title", None) or "").strip()
            idesc = str(getattr(inv, "description", None) or "").strip()
            curr = str(getattr(inv, "currency", None) or "").strip()
            amt = getattr(inv, "total_amount", None)
            amt_str = f"{amt} {curr}, smallest units" if amt is not None and curr else curr
            iparts = [p for p in (ititle, idesc) if p]
            base = " — ".join(iparts)
            if amt_str:
                base = f"{base} ({amt_str})" if base else amt_str
            lines.append(f"[Invoice: {base}]" if base else "[Invoice]")

        paid = getattr(msg, "paid_media", None)
        if paid is not None:
            stars = getattr(paid, "star_count", None)
            items_cnt = len(getattr(paid, "paid_media", None) or ())
            pparts: list[str] = []
            if items_cnt:
                pparts.append(f"{items_cnt} item(s)")
            if isinstance(stars, int) and not isinstance(stars, bool):
                pparts.append(f"{stars} Stars")
            lines.append(f"[Paid media: {', '.join(pparts)}]" if pparts else "[Paid media]")

        wad = getattr(msg, "web_app_data", None)
        if wad is not None:
            btn_txt = str(getattr(wad, "button_text", None) or "").strip()
            wdata = str(getattr(wad, "data", None) or "").strip()
            hdr = f'from "{btn_txt}"' if btn_txt else ""
            if len(wdata) > 500:
                wdata = wdata[:499].rstrip() + "…"
            lines.append(
                f"[Web App data {hdr}: {wdata}]".replace("  ", " ")
                if wdata
                else f"[Web App action {hdr}]".strip()
            )

        pinned = getattr(msg, "pinned_message", None)
        if pinned is not None:
            pmid = getattr(pinned, "message_id", None)
            id_str = f"#{pmid}" if isinstance(pmid, int) and not isinstance(pmid, bool) else ""
            ptxt = extract_message_text(pinned)
            pcontent = cls._describe_message_content(pinned)
            pbody = "\n".join(p for p in (pcontent, ptxt) if p).strip()
            if len(pbody) > 1000:
                pbody = pbody[:999].rstrip() + "…"
            if pbody:
                lines.append(
                    f"[User pinned message {id_str}: {pbody}]".replace("  ", " ")
                )
            else:
                lines.append(
                    f"[User pinned message {id_str}]".strip().replace(" ]", "]")
                )

        return "\n".join(lines) if lines else None

    @classmethod
    def _describe_message_content(cls, msg: Any) -> str | None:
        """Describe both downloadable media and non-file content on a message/external reply."""
        parts = [
            p
            for p in (
                cls._describe_message_media(msg),
                cls._describe_non_file_content(msg),
            )
            if p
        ]
        return "\n".join(parts) if parts else None

    @staticmethod
    def _describe_inline_keyboard(msg: Any) -> str | None:
        rm = getattr(msg, "reply_markup", None)
        rows = getattr(rm, "inline_keyboard", None)
        if not rows:
            return None
        btns: list[str] = []
        for row in rows:
            for btn in (row or ()):
                btxt = str(getattr(btn, "text", None) or "").strip()
                burl = str(
                    getattr(btn, "url", None)
                    or getattr(getattr(btn, "web_app", None), "url", None)
                    or ""
                ).strip()
                if not btxt and not burl:
                    continue
                if btxt and burl:
                    btns.append(f"[{btxt}]({burl})")
                elif btxt:
                    btns.append(f"[{btxt}]")
                else:
                    btns.append(burl)
                if len(btns) >= 12:
                    break
            if len(btns) >= 12:
                break
        return f"[Inline buttons: {', '.join(btns)}]" if btns else None

    def _format_extra_message_context(
        self, msg: Any, rendered_text: str = ""
    ) -> str | None:
        """Collect subtle per-message metadata lines (via_bot, sender_chat, links, non-file content)."""
        if msg is None:
            return None
        lines: list[str] = []

        via_bot = getattr(msg, "via_bot", None)
        if via_bot is not None:
            vlabel = _format_user_label(via_bot, self.bot_username) or "bot"
            lines.append(f"[Sent via inline bot {vlabel}]")

        if getattr(msg, "forward_origin", None) is None:
            schat = getattr(msg, "sender_chat", None)
            sig = str(getattr(msg, "author_signature", None) or "").strip()
            if schat is not None:
                clabel = _format_chat_label(schat) or "chat"
                note = f"[Sent on behalf of {clabel}"
                if sig:
                    note += f", signed by {sig}"
                lines.append(note + "]")
            elif sig:
                lines.append(f"[Author signature: {sig}]")

        lpo = getattr(msg, "link_preview_options", None)
        lpo_url = str(getattr(lpo, "url", None) or "").strip()
        if lpo_url and lpo_url not in (rendered_text or ""):
            lines.append(f"[Link preview URL: {lpo_url}]")

        non_file = self._describe_non_file_content(msg)
        if non_file:
            lines.append(non_file)

        if getattr(msg, "forward_origin", None) is not None:
            kb = self._describe_inline_keyboard(msg)
            if kb:
                lines.append(kb)

        return "\n".join(lines) if lines else None

    @classmethod
    def _extract_genuine_reply(cls, msg: Any) -> Any | None:
        """Return reply_to_message unless it is Telegram's automatic forum topic root."""
        reply_msg = getattr(msg, "reply_to_message", None)
        if reply_msg is None:
            return None
        if getattr(reply_msg, "forum_topic_created", None) is not None:
            return None
        thread_id = getattr(msg, "message_thread_id", None)
        reply_mid = getattr(reply_msg, "message_id", None)
        if (
            isinstance(thread_id, int)
            and isinstance(reply_mid, int)
            and reply_mid == thread_id
            and not extract_message_text(reply_msg)
            and cls._describe_message_content(reply_msg) is None
        ):
            return None
        return reply_msg

    def _describe_message_origin(self, origin: Any) -> str | None:
        """Describe a Telegram `MessageOrigin` object cleanly for agent context."""
        if origin is None:
            return None

        origin_type = str(getattr(origin, "type", "") or "").strip().lower()
        source_desc = ""

        if origin_type == "user" or getattr(origin, "sender_user", None) is not None:
            source_desc = (
                _format_user_label(getattr(origin, "sender_user", None), self.bot_username)
                or "unknown user"
            )
        elif (
            origin_type == "hidden_user"
            or getattr(origin, "sender_user_name", None) is not None
        ):
            hidden_name = str(getattr(origin, "sender_user_name", None) or "").strip()
            source_desc = hidden_name or "hidden user"
        elif origin_type == "chat" or getattr(origin, "sender_chat", None) is not None:
            chat = getattr(origin, "sender_chat", None)
            sig = str(getattr(origin, "author_signature", None) or "").strip()
            source_desc = _format_chat_label(chat) or "chat"
            if sig:
                source_desc += f", by {sig}"
        elif origin_type == "channel" or getattr(origin, "chat", None) is not None:
            chat = getattr(origin, "chat", None)
            chat_lbl = _format_chat_label(chat)
            mid = getattr(origin, "message_id", None)
            sig = str(getattr(origin, "author_signature", None) or "").strip()
            base = f"channel {chat_lbl}" if chat_lbl else "channel"
            if isinstance(mid, int) and not isinstance(mid, bool):
                base += f" #{mid}"
            if sig:
                base += f", by {sig}"
            source_desc = base
        else:
            source_desc = origin_type or "unknown source"

        date_str = _format_local_ts(getattr(origin, "date", None))
        if date_str:
            return f"{source_desc}, originally sent {date_str}"
        return source_desc

    def _describe_forward_origin(self, msg: Any) -> str | None:
        """Describe Telegram `forward_origin` metadata cleanly for agent context."""
        return self._describe_message_origin(getattr(msg, "forward_origin", None))

    def _format_forward_context(self, msg: Any) -> str | None:
        desc = self._describe_forward_origin(msg)
        if not desc:
            return None
        return f"[Forwarded from {desc}]"

    def _format_reply_context(self, msg: Any) -> str | None:
        """Format replied-to / external / story message provenance and content for the agent prompt."""
        reply_msg = self._extract_genuine_reply(msg)
        quote_text = extract_quote_text(msg)

        if reply_msg is None:
            ext = getattr(msg, "external_reply", None)
            if ext is not None:
                origin_desc = self._describe_message_origin(getattr(ext, "origin", None))
                ext_chat_lbl = _format_chat_label(getattr(ext, "chat", None))
                ext_mid = getattr(ext, "message_id", None)
                ext_mid_tag = (
                    f"#{ext_mid}"
                    if isinstance(ext_mid, int) and not isinstance(ext_mid, bool)
                    else ""
                )
                header_parts: list[str] = []
                if origin_desc:
                    header_parts.append(origin_desc)
                    if ext_chat_lbl and ext_chat_lbl not in origin_desc:
                        header_parts.append(f"in {ext_chat_lbl}")
                    if ext_mid_tag and ext_mid_tag not in origin_desc:
                        header_parts.append(ext_mid_tag)
                else:
                    if ext_chat_lbl:
                        header_parts.append(ext_chat_lbl)
                    if ext_mid_tag:
                        header_parts.append(ext_mid_tag)
                source_header = " ".join(header_parts) if header_parts else "external source"

                detail_lines: list[str] = []
                ext_content = self._describe_message_content(ext)
                if ext_content:
                    detail_lines.append(ext_content)
                ext_lpo_url = str(
                    getattr(getattr(ext, "link_preview_options", None), "url", None) or ""
                ).strip()
                if (
                    ext_lpo_url
                    and ext_lpo_url not in quote_text
                    and (not ext_content or ext_lpo_url not in ext_content)
                ):
                    detail_lines.append(f"[Link preview URL: {ext_lpo_url}]")
                details = "\n".join(detail_lines)

                if quote_text and details:
                    return (
                        f"[User is replying to an external message from {source_header} — quoted excerpt:\n"
                        f'"{quote_text}"\n'
                        f"{details}]"
                    )
                if quote_text:
                    return (
                        f"[User is replying to an external message from {source_header} — quoted excerpt:\n"
                        f'"{quote_text}"]'
                    )
                if details:
                    return f"[User is replying to an external message from {source_header}:\n{details}]"
                return f"[User is replying to an external message from {source_header}]"

            reply_story = getattr(msg, "reply_to_story", None)
            if reply_story is not None:
                schat = _format_chat_label(getattr(reply_story, "chat", None))
                sid = getattr(reply_story, "id", None)
                sparts: list[str] = []
                if schat:
                    sparts.append(f"from {schat}")
                if isinstance(sid, int) and not isinstance(sid, bool):
                    sparts.append(f"story #{sid}")
                suffix = f" ({', '.join(sparts)})" if sparts else ""
                if quote_text:
                    return (
                        f"[User is replying to a Telegram story{suffix} — quoted excerpt:\n"
                        f'"{quote_text}"]'
                    )
                return f"[User is replying to a Telegram story{suffix}]"

            if quote_text:
                return f'[User is replying with quoted excerpt:\n"{quote_text}"]'
            return None

        reply_mid = getattr(reply_msg, "message_id", None)
        ref = (
            self.store.get_message_ref(reply_mid)
            if isinstance(reply_mid, int)
            else None
        )
        reply_text = extract_message_text(reply_msg)
        content_desc = self._describe_message_content(reply_msg)
        kb_desc = self._describe_inline_keyboard(reply_msg)
        lpo_url = str(
            getattr(getattr(reply_msg, "link_preview_options", None), "url", None) or ""
        ).strip()
        content_parts: list[str] = []
        if content_desc:
            content_parts.append(content_desc)
        if reply_text:
            content_parts.append(reply_text)
        if lpo_url and lpo_url not in reply_text and (not content_desc or lpo_url not in content_desc):
            content_parts.append(f"[Link preview URL: {lpo_url}]")
        if kb_desc:
            content_parts.append(kb_desc)

        if content_parts:
            content = "\n".join(content_parts)
        elif ref and ref.get("preview"):
            content = str(ref["preview"])
        else:
            content = "(message content unavailable)"

        first_tok = reply_text.split(None, 1)[0] if reply_text else ""
        is_slash_cmd = bool(first_tok.startswith("/") and first_tok.count("/") == 1)
        id_tag = f"#{reply_mid}" if isinstance(reply_mid, int) else "unknown id"
        if ref is not None:
            sender = str(ref.get("sender") or "")
            if sender == SENDER_BOT_BRIDGE:
                sender_label = (
                    f"a bridge message ({id_tag}, not previously seen by you)"
                )
                unseen = True
            elif sender == SENDER_USER_COMMAND or (
                sender == SENDER_USER and is_slash_cmd
            ):
                sender_label = (
                    f"their own command handled by the bridge ({id_tag}, not previously seen by you)"
                )
                unseen = True
            elif sender == SENDER_BOT_IPC:
                sender_label = f"a bot/IPC notification message ({id_tag})"
                unseen = True
            elif sender == SENDER_BOT:
                sender_label = f"your earlier message ({id_tag})"
                unseen = False
            else:
                sender_label = f"their earlier message ({id_tag})"
                unseen = False
        else:
            from_user = getattr(reply_msg, "from_user", None)
            if getattr(from_user, "is_bot", False):
                sender_label = f"a bot/bridge message ({id_tag})"
                unseen = True
            elif is_slash_cmd:
                sender_label = (
                    f"a command message ({id_tag}, not previously seen by you)"
                )
                unseen = True
            elif from_user is not None:
                sender_label = f"their earlier message ({id_tag})"
                unseen = False
            else:
                sender_label = f"an earlier message ({id_tag})"
                unseen = True

        max_chars = 4096 if unseen else 2000
        if len(content) > max_chars:
            display_content = content[: max_chars - 1].rstrip() + "…"
        else:
            display_content = content

        meta_suffix = ""
        reply_fwd_desc = self._describe_forward_origin(reply_msg)
        if reply_fwd_desc:
            meta_suffix += f" — forwarded from {reply_fwd_desc}"
        elif getattr(reply_msg, "sender_chat", None) is not None:
            clbl = _format_chat_label(getattr(reply_msg, "sender_chat", None))
            if clbl:
                meta_suffix += f" — posted on behalf of {clbl}"

        via_bot = getattr(reply_msg, "via_bot", None)
        if via_bot is not None:
            vlabel = _format_user_label(via_bot, self.bot_username)
            if vlabel:
                meta_suffix += f" — via {vlabel}"

        subtargets: list[str] = []
        rt_task_id = getattr(msg, "reply_to_checklist_task_id", None)
        if isinstance(rt_task_id, int) and not isinstance(rt_task_id, bool):
            t_lbl = ""
            for t in (getattr(getattr(reply_msg, "checklist", None), "tasks", None) or ()):
                if getattr(t, "id", None) == rt_task_id:
                    t_lbl = str(getattr(t, "text", None) or "").strip()
                    break
            subtargets.append(
                f'checklist task #{rt_task_id} ("{t_lbl}")'
                if t_lbl
                else f"checklist task #{rt_task_id}"
            )
        rt_poll_opt_id = getattr(msg, "reply_to_poll_option_id", None)
        if isinstance(rt_poll_opt_id, str) and rt_poll_opt_id.strip():
            o_lbl = ""
            for opt in (getattr(getattr(reply_msg, "poll", None), "options", None) or ()):
                if getattr(opt, "persistent_id", None) == rt_poll_opt_id:
                    o_lbl = str(getattr(opt, "text", None) or "").strip()
                    break
            subtargets.append(
                f'poll option "{o_lbl}"' if o_lbl else f"poll option {rt_poll_opt_id}"
            )
        if subtargets:
            meta_suffix += f" — targeting {', '.join(subtargets)}"

        if quote_text and quote_text != display_content:
            return (
                f"[User is replying to {sender_label}{meta_suffix} — quoted excerpt:\n"
                f'"{quote_text}"\n'
                f"Full message:\n"
                f"{display_content}]"
            )
        return f"[User is replying to {sender_label}{meta_suffix}:\n{display_content}]"
