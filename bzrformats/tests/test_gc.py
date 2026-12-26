# Copyright (C) 2026 Breezy Developers
#
# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation; either version 2 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program; if not, write to the Free Software
# Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA 02110-1301 USA

"""Tests that the Rust classes do not keep reference cycles alive."""

import gc
import weakref

from .. import (
    chk_map,
    groupcompress,
    index,
    inventory,
    knit,
    lru_cache,
    pack,
    pack_repo,
)
from . import TestCase


class Owner:
    """An object that can refer to a wrapper that refers back to it."""

    def callback(self, *args):
        return True


class TestCyclesCollected(TestCase):
    def assertCycleCollected(self, wrap):
        owner = Owner()
        owner.wrapper = wrap(owner)
        ref = weakref.ref(owner)
        del owner
        gc.collect()
        self.assertIsNone(ref())

    @staticmethod
    def fill(cache, value):
        cache["key"] = value
        return cache

    def test_combined_graph_index(self):
        self.assertCycleCollected(
            lambda owner: index.CombinedGraphIndex([], reload_func=owner.callback)
        )

    def test_combined_graph_index_siblings(self):
        owner = Owner()
        a = index.CombinedGraphIndex([], reload_func=owner.callback)
        b = index.CombinedGraphIndex([])
        a.set_sibling_indices([b])
        b.set_sibling_indices([a])
        ref = weakref.ref(owner)
        del owner, a, b
        gc.collect()
        self.assertIsNone(ref())

    def test_direct_pack_access(self):
        self.assertCycleCollected(
            lambda owner: pack_repo._DirectPackAccess(
                {}, reload_func=owner.callback, flush_func=owner.callback
            )
        )

    def test_container_writer(self):
        self.assertCycleCollected(lambda owner: pack.ContainerWriter(owner.callback))

    def test_gc_graph_index(self):
        self.assertCycleCollected(
            lambda owner: groupcompress._GCGraphIndex(
                owner, owner.callback, add_callback=owner.callback
            )
        )

    def test_group_compress_versioned_files(self):
        self.assertCycleCollected(
            lambda owner: groupcompress.GroupCompressVersionedFiles(owner, owner)
        )

    def test_knit_graph_index(self):
        self.assertCycleCollected(
            lambda owner: knit._KnitGraphIndex(
                owner, owner.callback, add_callback=owner.callback
            )
        )

    def test_kndx_index(self):
        self.assertCycleCollected(
            lambda owner: knit._KndxIndex(
                None, None, owner.callback, owner.callback, owner.callback
            )
        )

    def test_knit_versioned_files(self):
        self.assertCycleCollected(
            lambda owner: knit.KnitVersionedFiles(
                owner, owner, reload_func=owner.callback
            )
        )

    def test_chk_map(self):
        self.assertCycleCollected(lambda owner: chk_map.CHKMap(owner, None))

    def test_chk_map_internal_node(self):
        def wrap(owner):
            node = chk_map.InternalNode()
            node._items[b"a"] = owner
            return node

        self.assertCycleCollected(wrap)

    def test_chk_inventory(self):
        def wrap(owner):
            inv = inventory.CHKInventory()
            inv.id_to_entry = chk_map.CHKMap(owner, None)
            return inv

        self.assertCycleCollected(wrap)

    def test_lru_cache(self):
        self.assertCycleCollected(lambda owner: self.fill(lru_cache.LRUCache(), owner))

    def test_lru_size_cache(self):
        self.assertCycleCollected(
            lambda owner: self.fill(
                lru_cache.LRUSizeCache(compute_size=lambda value: 1), owner
            )
        )

    def test_lru_size_cache_compute_size(self):
        self.assertCycleCollected(
            lambda owner: lru_cache.LRUSizeCache(compute_size=owner.callback)
        )

    def test_lru_cache_containing_itself(self):
        owner = Owner()
        cache = self.fill(lru_cache.LRUCache(), owner)
        cache["self"] = cache
        ref = weakref.ref(owner)
        del owner, cache
        gc.collect()
        self.assertIsNone(ref())

    def test_fifo_cache(self):
        self.assertCycleCollected(lambda owner: self.fill(lru_cache.FIFOCache(), owner))

    def test_fifo_cache_cleanup(self):
        def wrap(owner):
            cache = lru_cache.FIFOCache()
            cache.add("key", "value", cleanup=owner.callback)
            return cache

        self.assertCycleCollected(wrap)

    def test_fifo_size_cache_compute_size(self):
        self.assertCycleCollected(
            lambda owner: lru_cache.FIFOSizeCache(compute_size=owner.callback)
        )
