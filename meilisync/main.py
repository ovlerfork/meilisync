import asyncio
from typing import List, Optional

import typer
import yaml
from loguru import logger

from meilisync.discover import get_progress, get_source
from meilisync.event import EventCollection, has_synced_change
from meilisync.meili import Meili
from meilisync.progress import Progress
from meilisync.schemas import Event
from meilisync.settings import Settings
from meilisync.version import __VERSION__

app = typer.Typer()

DEFAULT_BATCH_SIZE = 10000
FLUSH_RETRY_DELAY = 10


async def flush(collection: EventCollection, meili: Meili, progress: Progress):
    """Send the queued events and save the position they reach once their tasks succeeded.

    Events that arrive meanwhile are not covered by that position. If anything fails, the events
    go back to the front of the queue and the saved position stays where it was.
    """
    position = collection.progress
    events = collection.pop_ordered_events
    try:
        await meili.wait_for_success(await meili.send_events(events))
    except BaseException:
        collection.requeue(events)
        raise
    if position:
        await progress.set(**position)


@app.callback()
def callback(
    context: typer.Context,
    config_file: str = typer.Option(
        "config.yml",
        "-c",
        "--config",
        help="Config file path",
    ),
):
    async def _():
        if context.invoked_subcommand == "version":
            return
        context.ensure_object(dict)
        with open(config_file) as f:
            config = f.read()
        settings = Settings.model_validate(yaml.safe_load(config))
        if settings.debug:
            logger.debug(settings)
        if settings.sentry:
            sentry = settings.sentry

            import sentry_sdk

            sentry_sdk.init(
                dsn=sentry.dsn,
                environment=sentry.environment,
            )
        progress = get_progress(settings.progress.type)(
            **settings.progress.model_dump(exclude={"type"})
        )
        current_progress = await progress.get()
        source = get_source(settings.source.type)(
            progress=current_progress,
            tables=settings.tables,
            **settings.source.model_dump(exclude={"type"}),
        )
        meilisearch = settings.meilisearch
        meili = Meili(
            meilisearch.api_url,
            meilisearch.api_key,
            settings.plugins_cls(),
            wait_for_task_timeout=meilisearch.wait_for_task_timeout,
            wait_for_task_interval=meilisearch.wait_for_task_interval,
        )
        context.obj["current_progress"] = current_progress
        context.obj["source"] = source
        context.obj["meili"] = meili
        context.obj["settings"] = settings
        context.obj["progress"] = progress

    asyncio.run(_())


@app.command(help="Show meilisync version")
def version():
    typer.echo(__VERSION__)


@app.command(help="Start meilisync")
def start(
    context: typer.Context,
):
    current_progress = context.obj["current_progress"]
    source = context.obj["source"]
    meili = context.obj["meili"]
    settings = context.obj["settings"]
    progress = context.obj["progress"]
    meili_settings = settings.meilisearch
    collection = EventCollection()
    insert_interval = meili_settings.insert_interval
    # Without insert_size a batch still needs a limit, as it is sent as a single request.
    flush_size = meili_settings.insert_size or (DEFAULT_BATCH_SIZE if insert_interval else 1)
    lock = None

    async def try_flush():
        try:
            async with lock:
                await flush(collection, meili, progress)
            return True
        except Exception as e:
            logger.exception(
                f"Error when insert data to MeiliSearch, "
                f"{collection.size} events are kept and will be sent again: {e}"
            )
            return False

    async def _():
        nonlocal current_progress
        full_sync_progress = None
        full_sync_performed = False
        for sync in settings.sync:
            if sync.full and not await meili.index_exists(sync.index_name):
                if current_progress is None:
                    current_progress = await source.get_current_progress()
                    source.set_progress(current_progress)
                    full_sync_progress = current_progress

                # get source_count = await source.get_count(sync)
                logger.info(f'Start full sync data from "{settings.source.type}" to MeiliSearch...')
                source_count = await source.get_count(sync)
                if source_count == 0:
                    logger.info(
                        f'No data found for table "{settings.source.database}.{sync.table}".'
                    )
                    continue
                logger.info(f"Source count: {source_count}")

                index = await meili.client.create_index(sync.index_name, primary_key=sync.pk)
                if sync.attributes:
                    logger.info(
                        f'Updating index "{sync.index_name}" settings with indexing configuration...'
                    )
                    settings_obj = await index.get_settings()
                    index_attrs = sync.index_attributes
                    settings_obj.searchable_attributes = index_attrs["searchable"]
                    settings_obj.sortable_attributes = index_attrs["sortable"]
                    settings_obj.filterable_attributes = index_attrs["filterable"]
                    task = await index.update_settings(settings_obj)
                    await meili.client.wait_for_task(
                        task_id=task.task_uid,
                        timeout_in_ms=meili.wait_for_task_timeout,
                        interval_in_ms=meili.wait_for_task_interval,
                    )
                    logger.info(f'Index settings for "{sync.index_name}" updated successfully')

                count = 0
                batch = 0
                tasks = []
                batch_size = meili_settings.insert_size or DEFAULT_BATCH_SIZE
                target_batch_count = source_count // batch_size + 1
                logger.info(f"Target batch count: {target_batch_count}")
                async for items in source.get_full_data(sync, batch_size):
                    count += len(items)
                    batch += 1
                    logger.debug(f"Batch {batch}/{target_batch_count} sending...")
                    task = await meili.add_data(sync, items)
                    if task:
                        tasks.append(task)
                await meili.wait_for_tasks(tasks)
                full_sync_performed = True
                if count:
                    logger.info(
                        f'Full data sync for table "{settings.source.database}.{sync.table}" '
                        f"done! {count} documents added."
                    )
                else:
                    logger.info(
                        f'No data found for table "{settings.source.database}.{sync.table}".'
                    )
        if full_sync_performed and full_sync_progress:
            await progress.set(**full_sync_progress)
        logger.info(f'Start increment sync data from "{settings.source.type}" to MeiliSearch...')
        if current_progress:
            collection.progress = dict(current_progress)
        async for event in source:
            if settings.debug:
                logger.debug(event)
            position = event.progress
            if isinstance(event, Event) and (sync := settings.get_sync(event.table)):
                event = await meili.handle_plugins_pre(sync, event)
                if has_synced_change(sync, event):
                    collection.add_event(sync, event)
            # Nothing may be awaited between queueing an event and moving the position past it,
            # or a flush could save the position of an event that was not in the queue yet.
            collection.progress = position
            # The timer saves the position of skipped events. Without a timer, and for the position
            # a source starts from, it is saved here.
            save_now = not insert_interval or not isinstance(event, Event)
            if collection.size >= flush_size or (save_now and not collection.size):
                while not await try_flush():
                    await asyncio.sleep(FLUSH_RETRY_DELAY)

    async def interval():
        if not insert_interval:
            return
        while True:
            await asyncio.sleep(insert_interval)
            await try_flush()

    async def run():
        nonlocal lock
        lock = asyncio.Lock()
        await asyncio.gather(_(), interval())

    asyncio.run(run())


@app.command(help="Refresh all data by swap index")
def refresh(
    context: typer.Context,
    table: Optional[List[str]] = typer.Option(
        None, "-t", "--table", help="Table name, if not set, all tables"
    ),
    size: int = typer.Option(
        10000, "-s", "--size", help="Size of data for each insert to be inserted into MeiliSearch"
    ),
):
    async def _():
        settings = context.obj["settings"]
        source = context.obj["source"]
        meili = context.obj["meili"]
        progress = context.obj["progress"]
        meili_settings = settings.meilisearch

        for sync in settings.sync:
            if not table or sync.table in table:
                current_progress = await source.get_current_progress()
                refresh_source = get_source(settings.source.type)(
                    progress=current_progress,
                    tables=[sync.table],
                    **settings.source.model_dump(exclude={"type"}),
                )
                collection = EventCollection()
                async with refresh_source:
                    count = await meili.refresh_data(
                        sync,
                        refresh_source.get_full_data(sync, size),
                        source=refresh_source,
                        collection=collection,
                        meili_settings=meili_settings,
                        progress=progress,
                        initial_progress=current_progress,
                    )
                if count:
                    logger.info(
                        f'Full data sync for table "{settings.source.database}.{sync.table}" '
                        f"done! {count} documents added."
                    )
                else:
                    logger.info(
                        f'No data found for table "{settings.source.database}.{sync.table}".'
                    )

    asyncio.run(_())


@app.command(
    help="Check whether the data in the database is consistent with the data in MeiliSearch"
)
def check(
    context: typer.Context,
    table: Optional[List[str]] = typer.Option(
        None, "-t", "--table", help="Table name, if not set, all tables"
    ),
):
    async def _():
        settings = context.obj["settings"]
        source = context.obj["source"]
        meili = context.obj["meili"]
        for sync in settings.sync:
            if not table or sync.table in table:
                count = await source.get_count(sync)
                meili_count = await meili.get_count(sync.index_name)
                if count == meili_count:
                    logger.info(
                        f'Table "{settings.source.database}.{sync.table}" '
                        f"is consistent with MeiliSearch, count: {count}."
                    )
                else:
                    logger.error(
                        f'Table "{settings.source.database}.{sync.table}" is inconsistent '
                        f"with MeiliSearch, Database count: {count}, "
                        f'MeiliSearch count: {meili_count}."'
                    )

    asyncio.run(_())


if __name__ == "__main__":
    app()
