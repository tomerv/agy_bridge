"""Inbound Telegram message, edit, reaction, poll answer, media, and queueing handlers."""

from __future__ import annotations

import asyncio
import html
import logging
import time
from pathlib import Path
from typing import Any

from telegram import Update
from telegram.ext import ContextTypes

from tg_context import _format_local_ts
from tg_helpers import (
    edit_message_safe,
    extract_message_metadata,
    extract_message_text,
    format_exception_text,
    render_message_entities,
)
from topic_state import (
    QueueItem,
    _edit_source_msgs,
    _PendingBatch,
    _render_prompt_from_parts,
)
from trace_log import preview_text
from workspace_mgr import GENERAL_THREAD_ID

LOGGER = logging.getLogger("agy-bridge")


class BridgeInboundMixin:
    """Mixin handling inbound Telegram updates, media downloads, batching, and queuing."""

    async def _on_message(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not self._check_auth(update) or not update.message:
            return
        msg = update.message
        thread_id = self.workspaces.normalize_thread_id(msg.message_thread_id)
        if isinstance(getattr(msg, "message_id", None), int):
            self.store.note_message_id(thread_id, msg.message_id)
        topic_label, label_auth = self._extract_topic_label_info(msg)
        if topic_label:
            self._apply_topic_label(thread_id, topic_label, authoritative=label_auth)

        if msg.forum_topic_created is not None:
            self._ensure_topic_provisioned(
                thread_id, label=topic_label, overwrite_label=True
            )
            created_model: str | None = None
            if self.store.get_topic_model(thread_id) is None:
                spec, reason = await self._select_default_model()
                self.store.set_topic_model(thread_id, spec)
                created_model = str(spec.get("preset") or spec.get("model") or "")
                note = (
                    f"🆕 Topic <b>{html.escape(topic_label or f'Topic {thread_id}')}</b> ready.\n"
                    f"🧠 Model: <b>{html.escape(spec['label'])}</b>"
                )
                if reason:
                    note += f"\n<i>({html.escape(reason)})</i>"
                note += "\n\nTap below or use <code>/model</code> to switch:"
                await self._send_html(
                    thread_id,
                    note,
                    reply_markup=self._model_picker_markup(thread_id),
                )
            self._log_action(
                "topic_created",
                tid=thread_id,
                label=topic_label,
                model=created_model,
            )

        service_notes: list[str] = []
        if getattr(msg, "forum_topic_edited", None) is not None:
            edited_topic = msg.forum_topic_edited
            edited_name = str(getattr(edited_topic, "name", None) or "").strip()
            if edited_name:
                service_notes.append(f'[Topic was renamed to "{edited_name}"]')
            else:
                service_notes.append("[Topic icon was updated]")
        if getattr(msg, "forum_topic_closed", None) is not None:
            service_notes.append("[Topic was closed]")
        if getattr(msg, "forum_topic_reopened", None) is not None:
            service_notes.append("[Topic was reopened]")
        if getattr(msg, "general_forum_topic_hidden", None) is not None:
            service_notes.append("[General topic was hidden]")
        if getattr(msg, "general_forum_topic_unhidden", None) is not None:
            service_notes.append("[General topic was unhidden]")
        if service_notes:
            self._ensure_topic_provisioned(
                thread_id, label=topic_label, overwrite_label=label_auth
            )
            note_text = " ".join(service_notes)
            if isinstance(getattr(msg, "message_id", None), int):
                svc_meta = extract_message_metadata(msg)
                self.store.record_message(
                    msg.message_id,
                    thread_id,
                    "user",
                    note_text,
                    kind="service",
                    full_text=note_text,
                    sent_at=svc_meta["sent_at"],
                )
            self.trace.log(
                "bridge",
                "topic_service_event",
                tid=thread_id,
                msg_id=getattr(msg, "message_id", None),
                notes=service_notes,
            )
            self._log_action(
                "topic_service_event",
                tid=thread_id,
                msg_id=getattr(msg, "message_id", None),
                notes=", ".join(service_notes),
                emit_trace=False,
            )
            q_notes = self._pending_topic_notes.setdefault(thread_id, [])
            for snote in service_notes:
                if snote not in q_notes:
                    q_notes.append(snote)
            if len(q_notes) > 5:
                del q_notes[:-5]

        has_media = any(
            getattr(msg, k, None)
            for k in (
                "document",
                "photo",
                "voice",
                "audio",
                "video",
                "video_note",
                "animation",
                "sticker",
            )
        )
        text = extract_message_text(msg)
        non_file_desc = self._describe_non_file_content(msg)
        has_ext_or_story = (
            getattr(msg, "external_reply", None) is not None
            or getattr(msg, "reply_to_story", None) is not None
        )
        if not text and not has_media and not non_file_desc and not has_ext_or_story:
            return

        poll = getattr(msg, "poll", None)
        if poll is not None and getattr(poll, "id", None) is not None:
            pid = str(poll.id)
            qtxt = render_message_entities(
                str(getattr(poll, "question", None) or ""),
                getattr(poll, "question_entities", None),
            ).strip()
            opts = [
                render_message_entities(
                    str(getattr(o, "text", None) or ""),
                    getattr(o, "text_entities", None),
                ).strip()
                for o in (getattr(poll, "options", None) or ())
            ]
            self._known_polls[pid] = (thread_id, qtxt, opts)
            if len(self._known_polls) > 200:
                self._known_polls.pop(next(iter(self._known_polls)), None)

        meta = extract_message_metadata(msg)
        genuine_reply = self._extract_genuine_reply(msg)
        reply_to_id = getattr(genuine_reply, "message_id", None)
        if not isinstance(reply_to_id, int) or isinstance(reply_to_id, bool):
            reply_to_id = None
        if text:
            rec_preview = text
        elif non_file_desc:
            rec_preview = non_file_desc
        elif meta["filename"]:
            rec_preview = f"[{meta['kind']}: {meta['filename']}]"
        elif meta["kind"] != "text":
            rec_preview = f"[{meta['kind']}]"
        else:
            rec_preview = "[media]"
        rec_full_text = text or non_file_desc or None
        self.store.record_message(
            msg.message_id,
            thread_id,
            "user",
            rec_preview,
            kind=meta["kind"],
            filename=meta["filename"],
            full_text=rec_full_text,
            media_group_id=meta["media_group_id"],
            reply_to_message_id=reply_to_id,
            sent_at=meta["sent_at"],
        )
        trace_extra: dict[str, Any] = {}
        if meta["kind"] != "text":
            trace_extra["kind"] = meta["kind"]
        if getattr(msg, "forward_origin", None) is not None:
            trace_extra["forwarded"] = True
        if getattr(msg, "external_reply", None) is not None:
            trace_extra["external_reply"] = True
        self.trace.log(
            "bridge",
            "user_message_received",
            tid=thread_id,
            msg_id=msg.message_id,
            reply_to_msg_id=reply_to_id,
            chars=len(text),
            has_media=has_media,
            preview=preview_text(rec_preview, 100),
            **trace_extra,
        )
        self._log_action(
            "user_message_received",
            tid=thread_id,
            msg_id=msg.message_id,
            kind=meta["kind"],
            chars=len(text),
            media_group_id=meta["media_group_id"],
            emit_trace=False,
        )
        batch_label = topic_label if label_auth else None
        if msg.media_group_id:
            await self._buffer_message(
                ("media", (thread_id, str(msg.media_group_id))),
                thread_id,
                msg,
                self.config.media_group_delay,
                label=batch_label,
            )
            return
        if self.config.message_burst_delay > 0:
            await self._buffer_message(
                ("text", thread_id),
                thread_id,
                msg,
                self.config.message_burst_delay,
                label=batch_label,
            )
            return
        await self._enqueue_user_messages(thread_id, [msg], label=batch_label)

    async def _on_edited_message(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not self._check_auth(update) or not update.edited_message:
            return
        msg = update.edited_message
        thread_id = self.workspaces.normalize_thread_id(msg.message_thread_id)
        topic_label, label_auth = self._extract_topic_label_info(msg)
        self._ensure_topic_provisioned(
            thread_id, label=topic_label, overwrite_label=label_auth
        )
        orig_text = extract_message_text(msg)
        edit_meta = extract_message_metadata(msg)
        lpo_url = str(
            getattr(getattr(msg, "link_preview_options", None), "url", None) or ""
        ).strip()
        non_file_edit = self._describe_non_file_content(msg)
        is_non_file_only = False

        if not orig_text:
            # Live-location updates arrive frequently as textless location edits; record silently.
            if getattr(msg, "location", None) is not None and getattr(msg, "venue", None) is None:
                loc_desc = non_file_edit or "[Location updated]"
                self.store.record_message(
                    msg.message_id,
                    thread_id,
                    "user",
                    loc_desc,
                    kind=edit_meta["kind"],
                    filename=edit_meta["filename"],
                    full_text=loc_desc,
                    media_group_id=edit_meta["media_group_id"],
                    sent_at=edit_meta["sent_at"],
                    edited=True,
                    edited_at=edit_meta["edited_at"],
                )
                for buf in list(self._batches.values()):
                    if buf.thread_id != thread_id:
                        continue
                    for idx, queued_msg in enumerate(buf.messages):
                        if getattr(queued_msg, "message_id", None) == msg.message_id:
                            buf.messages[idx] = msg
                            break
                self.trace.log(
                    "bridge",
                    "user_message_edited",
                    tid=thread_id,
                    msg_id=msg.message_id,
                    action="live_location_updated",
                )
                self._log_action(
                    "edited_message",
                    tid=thread_id,
                    msg_id=msg.message_id,
                    action="live_location_updated",
                    emit_trace=False,
                )
                return
            if not non_file_edit:
                return
            new_text = non_file_edit
            is_non_file_only = True
        else:
            new_text = orig_text
            if lpo_url and lpo_url not in new_text:
                new_text = f"{new_text}\n[Link preview URL: {lpo_url}]"

        def _record_edit() -> None:
            self.store.record_message(
                msg.message_id,
                thread_id,
                "user",
                new_text,
                kind=edit_meta["kind"],
                filename=edit_meta["filename"],
                full_text=new_text,
                media_group_id=edit_meta["media_group_id"],
                sent_at=edit_meta["sent_at"],
                edited=True,
                edited_at=edit_meta["edited_at"],
            )

        for buf in list(self._batches.values()):
            if buf.thread_id != thread_id:
                continue
            for idx, queued_msg in enumerate(buf.messages):
                if getattr(queued_msg, "message_id", None) == msg.message_id:
                    buf.messages[idx] = msg
                    _record_edit()
                    self.trace.log(
                        "bridge",
                        "user_message_edited",
                        tid=thread_id,
                        msg_id=msg.message_id,
                        chars=len(new_text),
                        action="updated_in_batch",
                        preview=preview_text(new_text, 100),
                    )
                    self._log_action(
                        "edited_message",
                        tid=thread_id,
                        msg_id=msg.message_id,
                        chars=len(new_text),
                        action="updated_in_batch",
                        emit_trace=False,
                    )
                    return

        hold = self.store.get_quota_hold(thread_id)
        if hold is not None:
            queued = list(self.store.list_topic_queues().get(thread_id, ()))
            for qdict in queued:
                if qdict.get("kind") != "prompt" or not isinstance(
                    qdict.get("source_msgs"), list
                ):
                    continue
                if _edit_source_msgs(qdict["source_msgs"], msg.message_id, new_text):
                    q_prefix = (
                        str(qdict["text_prefix"])
                        if isinstance(qdict.get("text_prefix"), str)
                        else None
                    )
                    rendered = _render_prompt_from_parts(
                        qdict["source_msgs"], text_prefix=q_prefix
                    )
                    if rendered:
                        qdict["text"] = rendered
                        if qdict.get("raw_prompt") is not None:
                            qdict["raw_prompt"] = rendered
                    self.store.set_topic_queue(thread_id, queued)
                    _record_edit()
                    self.trace.log(
                        "bridge",
                        "user_message_edited",
                        tid=thread_id,
                        msg_id=msg.message_id,
                        chars=len(new_text),
                        action="updated_in_quota_queue",
                        preview=preview_text(new_text, 100),
                    )
                    self._log_action(
                        "edited_message",
                        tid=thread_id,
                        msg_id=msg.message_id,
                        chars=len(new_text),
                        action="updated_in_quota_queue",
                        emit_trace=False,
                    )
                    await self._send_plain(
                        thread_id,
                        "✏️ Updated queued message in place.",
                        disable_notification=True,
                    )
                    return

            if (
                hold["kind"] == "prompt"
                and not hold.get("had_work")
                and hold.get("source_msgs")
            ):
                hold_msgs = [dict(m) for m in hold["source_msgs"]]
                if _edit_source_msgs(hold_msgs, msg.message_id, new_text):
                    h_prefix = (
                        str(hold["text_prefix"])
                        if isinstance(hold.get("text_prefix"), str)
                        else None
                    )
                    rendered = _render_prompt_from_parts(
                        hold_msgs, text_prefix=h_prefix
                    )
                    self.store.update_quota_hold_prompt(
                        thread_id,
                        prompt=rendered or new_text,
                        source_msgs=hold_msgs,
                        text_prefix=h_prefix,
                    )
                    _record_edit()
                    self.trace.log(
                        "bridge",
                        "user_message_edited",
                        tid=thread_id,
                        msg_id=msg.message_id,
                        chars=len(new_text),
                        action="updated_in_quota_hold",
                        preview=preview_text(new_text, 100),
                    )
                    self._log_action(
                        "edited_message",
                        tid=thread_id,
                        msg_id=msg.message_id,
                        chars=len(new_text),
                        action="updated_in_quota_hold",
                        emit_trace=False,
                    )
                    await self._send_plain(
                        thread_id,
                        "✏️ Updated held message in place.",
                        disable_notification=True,
                    )
                    return

        state = self.topics.get(thread_id)
        if state is not None:
            updated_in_queue = False
            for citem in state.carried_prompts:
                if citem.source_msgs and _edit_source_msgs(
                    citem.source_msgs, msg.message_id, new_text
                ):
                    rendered = _render_prompt_from_parts(
                        citem.source_msgs, text_prefix=citem.text_prefix
                    )
                    if rendered:
                        citem.text = rendered
                        if citem.raw_prompt is not None:
                            citem.raw_prompt = rendered
                    updated_in_queue = True
                    break
            if not updated_in_queue:
                updated_in_queue = state.queue.edit_message(msg.message_id, new_text)
            if updated_in_queue:
                self._sync_topic_queue(state)
                _record_edit()
                self.trace.log(
                    "bridge",
                    "user_message_edited",
                    tid=thread_id,
                    msg_id=msg.message_id,
                    chars=len(new_text),
                    action="updated_in_queue",
                    preview=preview_text(new_text, 100),
                )
                self._log_action(
                    "edited_message",
                    tid=thread_id,
                    msg_id=msg.message_id,
                    chars=len(new_text),
                    action="updated_in_queue",
                    emit_trace=False,
                )
                await self._send_plain(
                    thread_id,
                    "✏️ Updated queued message in place.",
                    disable_notification=True,
                )
                return

        prev_ref = self.store.get_message_ref(msg.message_id)
        _record_edit()
        edit_ts = _format_local_ts(getattr(msg, "edit_date", None))
        edit_part = f", edited {edit_ts}" if edit_ts else ""
        if prev_ref and prev_ref.get("preview"):
            text_prefix = (
                f'[User edited their previous message (#{msg.message_id}{edit_part}, previously: "{prev_ref["preview"]}")]\n\n'
                f"Updated message:\n"
            )
        else:
            text_prefix = (
                f"[User edited an earlier message (#{msg.message_id}{edit_part})]\n\n"
                f"Updated message:\n"
            )
        edit_entry: dict[str, Any] = {
            "msg_id": msg.message_id,
            "text": new_text if is_non_file_only else orig_text,
        }
        if (rc := self._format_reply_context(msg)):
            edit_entry["reply_context"] = rc
        if (fc := self._format_forward_context(msg)):
            edit_entry["forward_context"] = fc
        if not is_non_file_only and (
            mc := self._format_extra_message_context(msg, orig_text)
        ):
            edit_entry["meta_context"] = mc
        source_msgs = [edit_entry]
        prompt = _render_prompt_from_parts(source_msgs, text_prefix=text_prefix)
        self.trace.log(
            "bridge",
            "user_message_edited",
            tid=thread_id,
            msg_id=msg.message_id,
            chars=len(new_text),
            action="forwarded",
            preview=preview_text(new_text, 100),
        )
        self._log_action(
            "edited_message",
            tid=thread_id,
            msg_id=msg.message_id,
            chars=len(new_text),
            action="forwarded",
            emit_trace=False,
        )
        if self._questions.has_for_topic(thread_id):
            await self._dismiss_topic_question(
                thread_id, note="Answered via edited message"
            )
        await self._enqueue_prompt(
            thread_id, prompt, source_msgs=source_msgs, text_prefix=text_prefix
        )

    @staticmethod
    def _reaction_key(reaction: Any) -> str | None:
        emoji = getattr(reaction, "emoji", None)
        if isinstance(emoji, str) and emoji:
            return emoji
        custom_id = getattr(reaction, "custom_emoji_id", None)
        if isinstance(custom_id, str) and custom_id:
            return f"custom:{custom_id}"
        return None

    async def _on_message_reaction(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        self._record_update_id(update)
        mr = update.message_reaction
        if mr is None:
            return
        user_id = mr.user.id if mr.user else None
        chat_id = mr.chat.id if mr.chat else None
        if user_id != self.config.allowed_user_id or chat_id != self.config.allowed_chat_id:
            LOGGER.warning(
                "Unauthorized reaction rejected (user_id=%s, chat_id=%s)",
                user_id,
                chat_id,
            )
            return

        old_keys = {k for r in (mr.old_reaction or ()) if (k := self._reaction_key(r))}
        added = [
            k
            for r in (mr.new_reaction or ())
            if (k := self._reaction_key(r)) and k not in old_keys
        ]
        if not added:
            return

        ref = self.store.get_message_ref(mr.message_id)
        if ref is not None:
            thread_id = self.workspaces.normalize_thread_id(ref["thread_id"])
            prompt = f'[User reacted with {" ".join(added)} to {ref["sender"]} message (#{mr.message_id}): "{ref["preview"]}"]'
        else:
            thread_id = GENERAL_THREAD_ID
            prompt = f'[User reacted with {" ".join(added)} to unrecorded message #{mr.message_id} (message content not in bridge log — do not assume which message it was)]'

        self._ensure_topic_provisioned(thread_id)
        self._log_action(
            "message_reaction",
            tid=thread_id,
            msg_id=mr.message_id,
            added=" ".join(added),
        )
        await self._enqueue_prompt(thread_id, prompt)

    async def _on_poll_answer(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        self._record_update_id(update)
        pa = update.poll_answer
        if pa is None:
            return
        user_id = pa.user.id if pa.user else None
        if user_id != self.config.allowed_user_id:
            LOGGER.warning("Unauthorized poll_answer rejected (user_id=%s)", user_id)
            return
        pid = str(getattr(pa, "poll_id", "") or "")
        info = self._known_polls.get(pid)
        if info is not None:
            thread_id, question, opt_texts = info
        else:
            thread_id, question, opt_texts = GENERAL_THREAD_ID, "", []
        q_label = f'"{question}"' if question else f"#{pid}"
        opt_ids = list(getattr(pa, "option_ids", None) or ())
        if opt_ids:
            chosen = [
                opt_texts[i] if 0 <= i < len(opt_texts) else f"option #{i + 1}"
                for i in opt_ids
            ]
            prompt = f"[User voted in poll {q_label}: {', '.join(chosen)}]"
        else:
            prompt = f"[User retracted their vote in poll {q_label}]"
        self._ensure_topic_provisioned(thread_id)
        self.trace.log(
            "bridge",
            "poll_answer_received",
            tid=thread_id,
            poll_id=pid,
            option_ids=opt_ids,
        )
        self._log_action(
            "poll_answer",
            tid=thread_id,
            poll_id=pid,
            option_ids=opt_ids,
            emit_trace=False,
        )
        await self._enqueue_prompt(thread_id, prompt)

    # --- Media Download, Batching & Enqueue ---

    def _cancel_batch(self, key: tuple[str, Any]) -> None:
        buf = self._batches.pop(key, None)
        if buf is not None and buf.flush_task is not None and not buf.flush_task.done():
            buf.flush_task.cancel()

    def _cancel_all_batches(self) -> None:
        for buf in list(self._batches.values()):
            if buf.flush_task is not None and not buf.flush_task.done():
                buf.flush_task.cancel()
        self._batches.clear()

    async def _buffer_message(
        self,
        key: tuple[str, Any],
        thread_id: int,
        message: Any,
        delay: float,
        *,
        label: str | None = None,
    ) -> None:
        buf = self._batches.get(key)
        if buf is None:
            buf = _PendingBatch(thread_id=thread_id, label=label)
            self._batches[key] = buf
        elif label and not buf.label:
            buf.label = label
        buf.messages.append(message)
        if buf.flush_task is not None and not buf.flush_task.done():
            buf.flush_task.cancel()

        async def _flush() -> None:
            try:
                await asyncio.sleep(delay)
            except asyncio.CancelledError:
                return
            popped = self._batches.pop(key, None)
            if popped and popped.messages:
                await self._enqueue_user_messages(
                    popped.thread_id, popped.messages, label=popped.label
                )

        buf.flush_task = asyncio.create_task(_flush())

    async def _download_message_media(
        self, workspace: Path, message: Any
    ) -> list[tuple[Path, str | None]]:
        candidates: list[tuple[str, str, str | None]] = []
        doc = getattr(message, "document", None)
        if doc is not None and getattr(doc, "file_id", None):
            candidates.append(
                (
                    doc.file_id,
                    doc.file_name or "document.bin",
                    self._format_media_meta(message, "document", doc),
                )
            )
        photos = getattr(message, "photo", None)
        if photos:
            best = max(photos, key=lambda p: getattr(p, "file_size", None) or 0)
            if getattr(best, "file_id", None):
                uid = getattr(best, "file_unique_id", None) or best.file_id
                candidates.append(
                    (
                        best.file_id,
                        f"photo_{uid}.jpg",
                        self._format_media_meta(message, "photo", best),
                    )
                )
        for attr, default_name in (
            ("voice", "voice.ogg"),
            ("audio", "audio.mp3"),
            ("video", "video.mp4"),
            ("animation", "animation.mp4"),
        ):
            obj = getattr(message, attr, None)
            if obj is not None and getattr(obj, "file_id", None):
                candidates.append(
                    (
                        obj.file_id,
                        getattr(obj, "file_name", None) or default_name,
                        self._format_media_meta(message, attr, obj),
                    )
                )
        vnote = getattr(message, "video_note", None)
        if vnote is not None and getattr(vnote, "file_id", None):
            uid = str(getattr(vnote, "file_unique_id", None) or "clip").strip() or "clip"
            candidates.append(
                (
                    vnote.file_id,
                    f"video_note_{uid}.mp4",
                    self._format_media_meta(message, "video_note", vnote),
                )
            )
        sticker = getattr(message, "sticker", None)
        if sticker is not None:
            is_anim = bool(getattr(sticker, "is_animated", False))
            is_vid = bool(getattr(sticker, "is_video", False))
            uid = str(getattr(sticker, "file_unique_id", None) or "sticker").strip() or "sticker"
            thumb = getattr(sticker, "thumbnail", None)
            thumb_fid = getattr(thumb, "file_id", None) if thumb is not None else None
            if is_anim and thumb_fid:
                candidates.append(
                    (
                        thumb_fid,
                        f"sticker_{uid}_thumb.webp",
                        self._format_media_meta(
                            message, "sticker", sticker, thumb_only=True
                        ),
                    )
                )
            elif getattr(sticker, "file_id", None):
                ext = ".tgs" if is_anim else (".webm" if is_vid else ".webp")
                candidates.append(
                    (
                        sticker.file_id,
                        f"sticker_{uid}{ext}",
                        self._format_media_meta(message, "sticker", sticker),
                    )
                )

        saved: list[tuple[Path, str | None]] = []
        for file_id, fallback_name, media_meta in candidates:
            tg_file = await self.app.bot.get_file(file_id)
            data = bytes(await tg_file.download_as_bytearray())
            remote_name = Path(tg_file.file_path or fallback_name).name
            chosen_name = fallback_name
            if chosen_name.startswith("photo_") and "." in remote_name:
                chosen_name = f"photo_{remote_name}"
            elif not Path(chosen_name).suffix and Path(remote_name).suffix:
                chosen_name = chosen_name + Path(remote_name).suffix
            saved_path = self.workspaces.save_inbox_file(workspace, chosen_name, data)
            saved.append((saved_path, media_meta))
        if saved:
            tid = self.workspaces.thread_id_from_cwd(workspace)
            if tid is None:
                tid = self.workspaces.normalize_thread_id(
                    getattr(message, "message_thread_id", None)
                )
            self._log_action(
                "media_downloaded",
                tid=tid,
                count=len(saved),
                files=", ".join(p.name for p, _ in saved),
            )
        return saved

    async def _enqueue_user_messages(
        self, thread_id: int, messages: list[Any], label: str | None = None
    ) -> None:
        ws = self._ensure_topic_provisioned(thread_id, label=label)
        parts: list[dict[str, Any]] = []

        for msg in messages:
            txt = extract_message_text(msg)
            msg_files: list[str] = []
            download_failed = False
            try:
                for p, media_meta in await self._download_message_media(ws, msg):
                    rel = f"inbox/{p.name}"
                    msg_files.append(f"{rel} ({media_meta})" if media_meta else rel)
            except Exception as exc:
                download_failed = True
                err_text = format_exception_text(exc)
                LOGGER.exception("Failed downloading media for topic %s: %s", thread_id, err_text)
                await self._send_plain(
                    thread_id, f"⚠️ Failed to download attached file: {err_text}"
                )

            reply_ctx = self._format_reply_context(msg)
            forward_ctx = self._format_forward_context(msg)
            extra_ctx = self._format_extra_message_context(msg, txt)
            if download_failed and not msg_files:
                fallback_media = self._describe_message_media(msg)
                if fallback_media:
                    extra_ctx = (
                        f"{extra_ctx}\n{fallback_media}" if extra_ctx else fallback_media
                    )

            if (
                not txt
                and not msg_files
                and not extra_ctx
                and not reply_ctx
                and not forward_ctx
            ):
                continue
            raw_mid = getattr(msg, "message_id", None)
            entry: dict[str, Any] = {
                "msg_id": raw_mid
                if isinstance(raw_mid, int) and not isinstance(raw_mid, bool)
                else None,
                "text": txt,
            }
            if reply_ctx:
                entry["reply_context"] = reply_ctx
            if forward_ctx:
                entry["forward_context"] = forward_ctx
            if extra_ctx:
                entry["meta_context"] = extra_ctx
            if msg_files:
                entry["files"] = msg_files
            parts.append(entry)

        if not parts:
            return
        pending_notes = self._pending_topic_notes.pop(thread_id, [])
        if pending_notes:
            notes_block = "\n".join(pending_notes)
            prev_mc = str(parts[0].get("meta_context") or "").strip()
            parts[0]["meta_context"] = (
                f"{notes_block}\n{prev_mc}" if prev_mc else notes_block
            )
        prompt = _render_prompt_from_parts(parts)
        if not prompt:
            return
        source_msgs = [p for p in parts if isinstance(p.get("msg_id"), int)]

        if self._questions.has_for_topic(thread_id):
            await self._dismiss_topic_question(thread_id, note="Answered via text reply")

        await self._enqueue_prompt(thread_id, prompt, source_msgs=source_msgs)

    async def _enqueue_prompt(
        self,
        thread_id: int,
        prompt: str,
        *,
        source_msgs: list[dict[str, Any]] | None = None,
        text_prefix: str | None = None,
    ) -> None:
        tracked_msgs = [dict(m) for m in (source_msgs or ())]
        hold = self.store.get_quota_hold(thread_id)
        if hold is not None:
            queued = list(self.store.list_topic_queues().get(thread_id, ()))
            queued.append(
                {
                    "kind": "prompt",
                    "text": prompt,
                    "steered": False,
                    "resume_count": 0,
                    "resumed": False,
                    "quota_auto_resume": False,
                    "quota_retry_count": 0,
                    "raw_prompt": None,
                    "source_msgs": tracked_msgs,
                    "text_prefix": text_prefix,
                }
            )
            self.store.set_topic_queue(thread_id, queued)
            if time.time() >= float(hold["reset_at"]):
                self.trace.log(
                    "bridge",
                    "prompt_enqueued",
                    tid=thread_id,
                    chars=len(prompt),
                    busy=False,
                    active_kind=None,
                    action="released_quota_hold",
                )
                self._log_action(
                    "prompt_enqueued",
                    tid=thread_id,
                    kind="prompt",
                    chars=len(prompt),
                    outcome="released_quota_hold",
                    emit_trace=False,
                )
                await self._release_quota_hold(thread_id, reason="user_message")
                return
            self.trace.log(
                "bridge",
                "prompt_enqueued",
                tid=thread_id,
                chars=len(prompt),
                busy=False,
                active_kind=None,
                action="queued_quota_hold",
            )
            self._log_action(
                "prompt_enqueued",
                tid=thread_id,
                kind="prompt",
                chars=len(prompt),
                outcome="queued_quota_hold",
                emit_trace=False,
            )
            notice_id = hold.get("notice_msg_id")
            if isinstance(notice_id, int):
                try:
                    await edit_message_safe(
                        self.app.bot,
                        self.config.allowed_chat_id,
                        notice_id,
                        self._format_quota_hold_html(hold, len(queued)),
                        parse_mode="HTML",
                        reply_markup=self._quota_hold_markup(
                            thread_id, bool(hold["auto_resume"])
                        ),
                        retry_on_flood=False,
                    )
                except Exception:
                    pass
            rem_str = self._format_wait_short(
                max(0.0, float(hold["reset_at"]) - time.time())
            )
            tail = (
                "Auto-resume is scheduled."
                if hold["auto_resume"]
                else "Tap Schedule auto-resume above or send /resume when ready."
            )
            await self._send_plain(
                thread_id,
                f"📥 Queued ({len(queued)} message(s) waiting while quota resets in ~{rem_str}). {tail}",
                disable_notification=True,
            )
            return

        state = self._get_topic_state(thread_id)
        if self.config.mid_turn_mode == "send-immediately" and state.turn_busy:
            if state.active_kind == "compact":
                self.trace.log(
                    "bridge",
                    "prompt_enqueued",
                    tid=thread_id,
                    chars=len(prompt),
                    busy=state.turn_busy,
                    active_kind=state.active_kind,
                    action="queued_behind_compact",
                )
                self._log_action(
                    "prompt_enqueued",
                    tid=thread_id,
                    kind="prompt",
                    chars=len(prompt),
                    outcome="queued_behind_compact",
                    emit_trace=False,
                )
                await state.queue.put(
                    QueueItem(
                        kind="prompt",
                        thread_id=thread_id,
                        text=prompt,
                        source_msgs=tracked_msgs,
                        text_prefix=text_prefix,
                        waited_in_queue=True,
                    )
                )
                self._sync_topic_queue(state)
                await self._send_plain(
                    thread_id,
                    "🗜 Compaction in progress — your message is queued and will run right after it finishes.",
                    disable_notification=True,
                )
                return
            if state.queue.has_kind("new"):
                self.trace.log(
                    "bridge",
                    "prompt_enqueued",
                    tid=thread_id,
                    chars=len(prompt),
                    busy=state.turn_busy,
                    active_kind=state.active_kind,
                    action="queued_behind_new",
                )
                self._log_action(
                    "prompt_enqueued",
                    tid=thread_id,
                    kind="prompt",
                    chars=len(prompt),
                    outcome="queued_behind_new",
                    emit_trace=False,
                )
                await state.queue.put(
                    QueueItem(
                        kind="prompt",
                        thread_id=thread_id,
                        text=prompt,
                        source_msgs=tracked_msgs,
                        text_prefix=text_prefix,
                        waited_in_queue=True,
                    )
                )
                self._sync_topic_queue(state)
                return
            self.trace.log(
                "bridge",
                "prompt_enqueued",
                tid=thread_id,
                chars=len(prompt),
                busy=state.turn_busy,
                active_kind=state.active_kind,
                action="steered",
            )
            self._log_action(
                "prompt_enqueued",
                tid=thread_id,
                kind="prompt",
                chars=len(prompt),
                outcome="steered",
                emit_trace=False,
            )
            state.steered = True
            await state.queue.put_before_compact(
                QueueItem(
                    kind="prompt",
                    thread_id=thread_id,
                    text=prompt,
                    steered=True,
                    source_msgs=tracked_msgs,
                    text_prefix=text_prefix,
                    waited_in_queue=True,
                )
            )
            self._sync_topic_queue(state)
            if state.active_run is not None:
                state.active_run.cancel()
            else:
                state.pending_cancel = True
            return

        waited = state.turn_busy or not state.queue.empty()
        self.trace.log(
            "bridge",
            "prompt_enqueued",
            tid=thread_id,
            chars=len(prompt),
            busy=state.turn_busy,
            active_kind=state.active_kind,
            action="queued",
        )
        self._log_action(
            "prompt_enqueued",
            tid=thread_id,
            kind="prompt",
            chars=len(prompt),
            outcome="queued" if waited else "started",
            emit_trace=False,
        )
        await state.queue.put(
            QueueItem(
                kind="prompt",
                thread_id=thread_id,
                text=prompt,
                source_msgs=tracked_msgs,
                text_prefix=text_prefix,
                waited_in_queue=waited,
            )
        )
        self._sync_topic_queue(state)
