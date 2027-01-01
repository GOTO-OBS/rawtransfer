import queue
import unittest

from rawtransfer.watcher import TaskQueue


class TaskQueueTest(unittest.TestCase):
    def setUp(self):
        self.tasks = TaskQueue(num_workers=0)

    def test_duplicate_keeps_its_original_position(self):
        for item in (3, 1, 3, 2):
            self.tasks.put(item)

        self.assertEqual([self.tasks.get_nowait() for _ in range(3)], [3, 1, 2])
        with self.assertRaises(queue.Empty):
            self.tasks.get_nowait()

    def test_duplicate_only_needs_one_task_done(self):
        self.tasks.add_task(str, "image.fits")
        self.tasks.add_task(str, "image.fits")

        self.tasks.get_nowait()
        self.tasks.task_done()
        self.assertEqual(self.tasks.unfinished_tasks, 0)

    def test_requeued_task_goes_to_the_back(self):
        self.tasks.put(1)
        self.tasks.put(2)
        first = self.tasks.get_nowait()
        self.tasks.put(first)
        self.tasks.task_done()

        self.assertEqual(self.tasks.get_nowait(), 2)
        self.assertEqual(self.tasks.get_nowait(), 1)
