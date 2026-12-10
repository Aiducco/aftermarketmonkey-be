"""
Rebuild the Meilisearch direct-brand parts index (see ``src/search/direct_brands_index.py``).

    manage.py index_direct_brands_meilisearch          # configure + rebuild (~1,300 docs, seconds)
    manage.py index_direct_brands_meilisearch --setup  # configure only

sync_demon and the hourly ingest_all_providers run the rebuild after each Demon import.
"""
from django.core.management.base import BaseCommand, CommandError

from src.search import direct_brands_index


class Command(BaseCommand):
    help = "Configure and rebuild the Meilisearch direct-brand parts index."

    def add_arguments(self, parser):
        parser.add_argument("--setup", action="store_true", help="Only create / configure the index.")

    def handle(self, *args, **options):
        if not direct_brands_index.is_configured():
            raise CommandError("Meilisearch is not configured (MEILISEARCH_HOST / MEILISEARCH_MASTER_KEY).")
        if options["setup"]:
            if not direct_brands_index.setup_index():
                raise CommandError("Direct-brand index setup failed.")
            self.stdout.write("Direct-brand index configured.")
            return
        uploaded, deleted = direct_brands_index.reindex()
        self.stdout.write("Direct-brand index rebuilt: {} documents, {} removed.".format(uploaded, deleted))
