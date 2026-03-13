
# source_sftp_bulk/source.py
import logging
from typing import Any, Mapping, Optional, Dict, List

from airbyte_cdk import ConfiguredAirbyteCatalog, TState
from airbyte_cdk.sources.file_based.file_based_source import FileBasedSource
from airbyte_cdk.sources.file_based.stream.cursor.default_file_based_cursor import DefaultFileBasedCursor

from source_sftp_bulk.spec import SourceSFTPBulkSpec
from source_sftp_bulk.stream_reader import SourceSFTPBulkStreamReader

logger = logging.getLogger("airbyte")


class SourceSFTPBulk(FileBasedSource):
    def __init__(
        self,
        catalog: Optional[ConfiguredAirbyteCatalog],
        config: Optional[Mapping[str, Any]],
        state: Optional[TState],
    ):
        super().__init__(
            stream_reader=SourceSFTPBulkStreamReader(),
            spec_class=SourceSFTPBulkSpec,
            catalog=catalog,
            config=config,
            state=state,
            cursor_cls=DefaultFileBasedCursor,
            # ⚠️ ne pas ajouter stream_cls / stream_factory sur ta version CDK
        )

    def read(
        self,
        logger: logging.Logger,
        config: Mapping[str, Any],
        catalog: ConfiguredAirbyteCatalog,
        state: Optional[TState],
    ):

        # 1) Lecture standard
        yield from super().read(logger, config, catalog, state)

        # 2) Cleanup post-run (delete-after-ingest)
        if not config.get("delete_after_read", False):
            return

        logger.info("[DELETE] delete_after_read=True → starting post-run cleanup")
        try:
            # Force la connexion SFTP une fois
            _ = self.stream_reader.sftp_client
        except Exception as e:
            logger.warning(f"[DELETE] Could not init SFTP client: {e}")
            return  # on n'empêche pas la sync

        # Récupère les globs de chaque stream dans la config
        streams: List[Dict[str, Any]] = list(config.get("streams", [])) if isinstance(config.get("streams", []), list) else []
        if not streams:
            logger.info("[DELETE] No streams in config → nothing to delete")
            return

        total_streams = 0
        for s in streams:
            globs = s.get("globs", []) or []
            if not isinstance(globs, list):
                logger.warning(f"[DELETE] Invalid globs in stream config: {globs!r}")
                continue

            total_streams += 1
            logger.info(f"[DELETE] Cleaning files for stream globs={globs}")
            try:
                # Supprime tous les fichiers découverts avec la même logique que la lecture
                self.stream_reader.delete_all_matching_files(globs=globs, logger=logger)
            except Exception as e:
                logger.warning(f"[DELETE] cleanup error for globs={globs}: {e}")

        logger.info(f"[DELETE] Post-run cleanup done on {total_streams} stream(s)")
