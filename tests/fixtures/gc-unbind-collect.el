;; alloc.c:Fgarbage_collect binds symbols-with-pos-enabled around
;; garbage_collect, which a throw out of post-gc-hook and a signal out of
;; undo-outer-limit-function (compact_buffer's call of it) leave.  Each
;; function takes itself off first: the watcher's own collection would
;; call it again.
(unbind-watch 'symbols-with-pos-enabled)
(unbind-report
 (list
  (unbind-case symbols-with-pos-enabled
    (let ((post-gc-hook
           (list (lambda ()
                   (setq post-gc-hook nil)
                   (unbind-throw "post-gc-hook")))))
      (garbage-collect)))
  (unbind-case symbols-with-pos-enabled
    (with-current-buffer (get-buffer-create "unbind-undo")
      (buffer-enable-undo)
      (dotimes (_ 300)
        (insert "abcdefghij")
        (delete-region (point-min) (+ (point-min) 3)))
      (let ((undo-outer-limit 200)
            (undo-outer-limit-function
             (lambda (_size)
               (setq undo-outer-limit-function nil)
               (unbind-fail "undo-outer-limit"))))
        (garbage-collect))))))
