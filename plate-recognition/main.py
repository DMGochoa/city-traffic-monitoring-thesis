import os
import cv2
import torch
from sort.sort import *
from ultralytics import YOLO
from utils import get_car, read_license_plate, write_csv

# Load Models
device = (
    "cuda"
    if torch.cuda.is_available()
    else "mps"
    if torch.backends.mps.is_available()
    else "cpu"
)

print('Using {} device'.format(device))
coco_model = YOLO('yolov8l.pt')
coco_model.to(device)
model_path = os.path.join(
    '.',
    'runs',
    'detect',
    'train4',
    'weights',
    'best.pt'
)
license_plate_detector = YOLO(model_path)
license_plate_detector.to(device)

# Load Video
video_path = os.path.join(
    '.',
    'plate-recognition',
    'example.mp4'
)
cap = cv2.VideoCapture(video_path)

vehicles = [2, 3, 5, 7]
results = {}
mot_tracker = Sort()

# read frames
frame_nmr = -1
ret = True
while ret:
    frame_nmr += 1
    ret, frame = cap.read()
    if ret:
        results[frame_nmr] = {}
        # detect vehicles
        detections = coco_model(frame)[0]
        detections_ = []
        for detection in detections.boxes.data.tolist():
            x1, y1, x2, y2, score, class_id = detection
            if int(class_id) in vehicles:
                detections_.append([x1, y1, x2, y2, score])

        # track vehicles
        try:
            track_ids = mot_tracker.update(np.asarray(detections_))
        except:
            print('No detections')

        # detect license plates
        license_plates = license_plate_detector(frame)[0]
        for license_plate in license_plates.boxes.data.tolist():
            x1, y1, x2, y2, score, class_id = license_plate

            # assign license plate to car
            xcar1, ycar1, xcar2, ycar2, car_id = get_car(license_plate, track_ids)

            if car_id != -1:
                # crop license plate
                license_plate_crop = frame[int(y1):int(y2), int(x1): int(x2), :]

                # process license plate
                license_plate_crop_gray = cv2.cvtColor(license_plate_crop, cv2.COLOR_BGR2GRAY)
                _, license_plate_crop_thresh = cv2.threshold(license_plate_crop_gray, 64, 255, cv2.THRESH_BINARY_INV)

                # read license plate number
                license_plate_text, license_plate_text_score = read_license_plate(
                    license_plate_crop_thresh,
                    treshhold=0
                )

                if license_plate_text is not None:
                    results[frame_nmr][car_id] = {
                        'car': {
                            'bbox': [xcar1, ycar1, xcar2, ycar2]
                        },
                        'license_plate': {
                            'bbox': [x1, y1, x2, y2],
                            'text': license_plate_text,
                            'bbox_score': score,
                            'text_score': license_plate_text_score
                        }
                    }

# write results
write_csv(results, './test.csv')